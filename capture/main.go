// capture reads committed changes from Postgres's write-ahead log through a logical
// replication slot and hands whole transactions to a sink. It tells Postgres it's done
// with a position only after the sink has made everything up to it durable, so a crash
// anywhere makes Postgres resend, never skip.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

type config struct {
	dsn         string
	slot        string
	publication string
	out         string
	sink        string
	brokers     string
	prefix      string
	partitions  int
	kafkaWait   time.Duration
	batch       int
	flushEvery  time.Duration
	statusEvery time.Duration
	metrics     string
	snapshot    bool
	chunk       int
	dieAfter    int
}

func main() {
	var c config
	flag.StringVar(&c.dsn, "dsn", "postgres://shop:shop@localhost:15432/shop", "source database")
	flag.StringVar(&c.slot, "slot", "lakeshore", "replication slot, created if missing")
	flag.StringVar(&c.publication, "publication", "lakeshore", "publication to read")
	flag.StringVar(&c.sink, "sink", "file", "where transactions go: file or kafka")
	flag.StringVar(&c.out, "out", "runs/changes.jsonl", "file sink path")
	flag.StringVar(&c.brokers, "brokers", "localhost:19092", "kafka brokers, comma separated")
	flag.StringVar(&c.prefix, "prefix", "shop", "kafka topics are <prefix>.<table>")
	flag.IntVar(&c.partitions, "partitions", 3, "partitions for new table topics")
	flag.DurationVar(&c.kafkaWait, "kafka-timeout", time.Minute, "give up on a flush kafka hasn't acknowledged by then")
	flag.IntVar(&c.batch, "batch", 500, "flush after this many transactions")
	flag.DurationVar(&c.flushEvery, "flush-every", 200*time.Millisecond, "flush at least this often")
	flag.DurationVar(&c.statusEvery, "status-every", 5*time.Second, "report progress to postgres this often")
	flag.StringVar(&c.metrics, "metrics", "", "serve prometheus metrics on this address, like :9201")
	flag.BoolVar(&c.snapshot, "snapshot", true, "copy the rows already in the tables when the slot is new")
	flag.IntVar(&c.chunk, "snapshot-chunk", 1000, "rows per snapshot chunk")
	flag.IntVar(&c.dieAfter, "die-after-snapshot-chunks", 0, "fault injection: exit after this many snapshot chunks")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var sink Sink
	var err error
	switch c.sink {
	case "file":
		sink, err = OpenFileSink(c.out)
	case "kafka":
		sink, err = OpenKafkaSink(ctx, c.brokers, c.prefix, int32(c.partitions), c.kafkaWait)
		c.out = "kafka " + c.brokers
	default:
		err = fmt.Errorf("unknown sink %q", c.sink)
	}
	if err != nil {
		log.Fatalf("open sink: %v", err)
	}
	err = run(ctx, c, sink)
	if cerr := sink.Close(); cerr != nil && err == nil {
		err = cerr
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

type capturer struct {
	cfg      config
	repl     *pgconn.PgConn
	meta     *pgconn.PgConn
	sink     Sink
	rels     map[uint32]*Relation
	keys     map[string][]string
	cur      *Txn
	unsynced int
	flushed  time.Time
	walEnd   pglogrepl.LSN
	idleEnd  pglogrepl.LSN
	txns     int
	changes  int
	skipped  int
	m        *Metrics
}

func connect(ctx context.Context, dsn string, replication bool) (*pgconn.PgConn, error) {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	// pgoutput formats values with the walsender's settings. Fix them so timestamps
	// always arrive in UTC and ISO form, whatever the server default is.
	cfg.RuntimeParams["TimeZone"] = "UTC"
	cfg.RuntimeParams["DateStyle"] = "ISO"
	cfg.RuntimeParams["application_name"] = "lakeshore-capture"
	if replication {
		cfg.RuntimeParams["replication"] = "database"
	}
	return pgconn.ConnectConfig(ctx, cfg)
}

func run(ctx context.Context, cfg config, sink Sink) error {
	repl, err := connect(ctx, cfg.dsn, true)
	if err != nil {
		return fmt.Errorf("replication connection: %w", err)
	}
	defer repl.Close(context.Background())
	meta, err := connect(ctx, cfg.dsn, false)
	if err != nil {
		return fmt.Errorf("metadata connection: %w", err)
	}
	defer meta.Close(context.Background())

	c := &capturer{cfg: cfg, repl: repl, meta: meta, sink: sink, rels: map[uint32]*Relation{},
		keys: map[string][]string{}, flushed: time.Now(), m: &Metrics{started: time.Now()}}
	if err := c.ensureSlot(ctx); err != nil {
		return err
	}

	start := pglogrepl.LSN(sink.Last())
	err = pglogrepl.StartReplication(ctx, repl, cfg.slot, start, pglogrepl.StartReplicationOptions{
		PluginArgs: []string{"proto_version '1'", fmt.Sprintf("publication_names '%s'", cfg.publication)},
	})
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	log.Printf("streaming slot %s from %s into %s", cfg.slot, start, cfg.out)

	if cfg.metrics != "" {
		c.m.serve(cfg.metrics)
	}
	return c.loop(ctx)
}

func (c *capturer) loop(ctx context.Context) error {
	nextStatus := time.Now()
	nextLog := time.Now().Add(10 * time.Second)
	for {
		if c.unsynced > 0 && time.Since(c.flushed) >= c.cfg.flushEvery {
			if err := c.flush(); err != nil {
				return err
			}
		}
		now := time.Now()
		if now.After(nextStatus) {
			if err := c.status(false); err != nil {
				return err
			}
			nextStatus = now.Add(c.cfg.statusEvery)
		}
		if now.After(nextLog) {
			log.Printf("%d transactions, %d changes, %d resent and skipped, confirmed %s, server at %s",
				c.txns, c.changes, c.skipped, pglogrepl.LSN(c.sink.Last()), c.walEnd)
			nextLog = now.Add(10 * time.Second)
		}

		wait, cancel := context.WithTimeout(ctx, c.cfg.flushEvery)
		raw, err := c.repl.ReceiveMessage(wait)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return c.shutdown()
			}
			if pgconn.Timeout(err) {
				continue
			}
			return fmt.Errorf("receive: %w", err)
		}
		switch msg := raw.(type) {
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("postgres: %s", msg.Message)
		case *pgproto3.CopyData:
			if err := c.copyData(ctx, msg.Data); err != nil {
				return err
			}
		}
	}
}

func (c *capturer) copyData(ctx context.Context, data []byte) error {
	switch data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		ka, err := pglogrepl.ParsePrimaryKeepaliveMessage(data[1:])
		if err != nil {
			return err
		}
		c.walEnd = ka.ServerWALEnd
		c.m.serverEnd.Store(uint64(ka.ServerWALEnd))
		// A keepalive carries the position the walsender has sent everything up to, and it
		// arrives after all of those messages. So when nothing is buffered or unflushed,
		// everything before it is either durable or wasn't for us.
		if ka.ServerWALEnd > c.idleEnd {
			c.idleEnd = ka.ServerWALEnd
		}
		if ka.ReplyRequested {
			return c.status(false)
		}
	case pglogrepl.XLogDataByteID:
		x, err := pglogrepl.ParseXLogData(data[1:])
		if err != nil {
			return err
		}
		if x.ServerWALEnd > c.walEnd {
			c.walEnd = x.ServerWALEnd
		}
		return c.message(ctx, x.WALData)
	}
	return nil
}

func (c *capturer) message(ctx context.Context, data []byte) error {
	m, err := pglogrepl.Parse(data)
	if err != nil {
		return err
	}
	switch m := m.(type) {
	case *pglogrepl.RelationMessage:
		rel := relationFrom(m)
		key, err := c.primaryKey(ctx, m.Namespace, m.RelationName)
		if err != nil {
			return err
		}
		rel.Key = key
		c.rels[m.RelationID] = rel
	case *pglogrepl.BeginMessage:
		c.cur = &Txn{Xid: m.Xid, CommitTime: m.CommitTime.UTC().Format(time.RFC3339Nano)}
	case *pglogrepl.InsertMessage:
		rel, err := c.rel(m.RelationID)
		if err != nil {
			return err
		}
		row, err := rel.Row(m.Tuple)
		if err != nil {
			return err
		}
		c.add(Change{Table: rel.Table, Op: "insert", Key: keyOf(row, rel.Key), Row: row, Columns: rel.Columns})
	case *pglogrepl.UpdateMessage:
		rel, err := c.rel(m.RelationID)
		if err != nil {
			return err
		}
		old, err := rel.Row(m.OldTuple)
		if err != nil {
			return err
		}
		row, err := rel.Row(m.NewTuple)
		if err != nil {
			return err
		}
		fill(row, old)
		key := keyOf(row, rel.Key)
		if old != nil {
			key = keyOf(old, rel.Key)
		}
		c.add(Change{Table: rel.Table, Op: "update", Key: key, Row: row, Before: old, Columns: rel.Columns})
	case *pglogrepl.DeleteMessage:
		rel, err := c.rel(m.RelationID)
		if err != nil {
			return err
		}
		old, err := rel.Row(m.OldTuple)
		if err != nil {
			return err
		}
		c.add(Change{Table: rel.Table, Op: "delete", Key: keyOf(old, rel.Key), Row: old, Columns: rel.Columns})
	case *pglogrepl.TruncateMessage:
		return errors.New("TRUNCATE on a published table: lakeshore stops rather than guess what the lake should do")
	case *pglogrepl.CommitMessage:
		return c.commit(m)
	}
	return nil
}

func (c *capturer) rel(id uint32) (*Relation, error) {
	r, ok := c.rels[id]
	if !ok {
		return nil, fmt.Errorf("change for relation %d before its description", id)
	}
	return r, nil
}

func (c *capturer) add(ch Change) {
	c.cur.Changes = append(c.cur.Changes, ch)
}

func (c *capturer) commit(m *pglogrepl.CommitMessage) error {
	t := c.cur
	c.cur = nil
	if t == nil || len(t.Changes) == 0 {
		return nil
	}
	t.Commit = m.CommitLSN.String()
	t.End = uint64(m.TransactionEndLSN)
	if t.End <= c.sink.Last() {
		// Postgres resends from the last position we confirmed. We already have this one.
		c.skipped++
		c.m.skipped.Add(1)
		return nil
	}
	if err := c.sink.Write(t); err != nil {
		return err
	}
	c.txns++
	c.changes += len(t.Changes)
	c.m.txns.Add(1)
	c.m.changes.Add(int64(len(t.Changes)))
	c.unsynced++
	if c.unsynced >= c.cfg.batch {
		return c.flush()
	}
	return nil
}

func (c *capturer) flush() error {
	if err := c.sink.Flush(); err != nil {
		return fmt.Errorf("flush: %w", err)
	}
	c.unsynced = 0
	c.flushed = time.Now()
	c.m.flushes.Add(1)
	// Confirm right away: the less Postgres has to resend after a crash, the fewer repeats.
	return c.status(false)
}

// status tells Postgres how far we are durable. Postgres may then recycle WAL before it.
// With no transaction in flight it confirms up to the last keepalive too: otherwise WAL
// written for other tables or databases would pile up behind an idle slot forever.
func (c *capturer) status(reply bool) error {
	pos := pglogrepl.LSN(c.sink.Last())
	if c.cur == nil && c.unsynced == 0 && c.idleEnd > pos {
		pos = c.idleEnd
	}
	c.m.confirmed.Store(uint64(pos))
	return pglogrepl.SendStandbyStatusUpdate(context.Background(), c.repl, pglogrepl.StandbyStatusUpdate{
		WALWritePosition: pos, WALFlushPosition: pos, WALApplyPosition: pos, ReplyRequested: reply,
	})
}

func (c *capturer) shutdown() error {
	if err := c.flush(); err != nil {
		return err
	}
	if err := c.status(false); err != nil {
		return err
	}
	log.Printf("stopped: %d transactions, %d changes, confirmed %s", c.txns, c.changes, pglogrepl.LSN(c.sink.Last()))
	return context.Canceled
}

// primaryKey looks up a table's real primary key. pgoutput marks replica identity
// columns, and with replica identity full that is every column, so it can't be used.
func (c *capturer) primaryKey(ctx context.Context, schema, table string) ([]string, error) {
	name := schema + "." + table
	if k, ok := c.keys[name]; ok {
		return k, nil
	}
	q := fmt.Sprintf(`select a.attname from pg_index i
		join pg_attribute a on a.attrelid = i.indrelid and a.attnum = any(i.indkey)
		where i.indrelid = '%s'::regclass and i.indisprimary
		order by array_position(i.indkey, a.attnum)`, pgIdent(schema)+"."+pgIdent(table))
	res := c.meta.ExecParams(ctx, q, nil, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, fmt.Errorf("primary key of %s: %w", name, res.Err)
	}
	var key []string
	for _, row := range res.Rows {
		key = append(key, string(row[0]))
	}
	if len(key) == 0 {
		return nil, fmt.Errorf("%s has no primary key; lakeshore needs one to keep rows in order", name)
	}
	c.keys[name] = key
	return key, nil
}

func pgIdent(s string) string {
	return `"` + s + `"`
}

// ensureSlot creates the slot if there is none, taking the initial snapshot through it. A
// slot whose snapshot never completed is dropped and made again.
func (c *capturer) ensureSlot(ctx context.Context) error {
	exists, err := slotExists(ctx, c.meta, c.cfg.slot)
	if err != nil {
		return err
	}
	if exists && c.cfg.snapshot {
		done, err := c.sink.SnapshotDone(c.cfg.slot)
		if err != nil {
			return fmt.Errorf("snapshot marker: %w", err)
		}
		if !done {
			log.Printf("slot %s has no completed snapshot; dropping it and starting over", c.cfg.slot)
			if err := dropSlot(ctx, c.meta, c.cfg.slot); err != nil {
				return fmt.Errorf("drop slot: %w", err)
			}
			exists = false
		}
	}
	if exists {
		return nil
	}
	action := "NOEXPORT_SNAPSHOT"
	if c.cfg.snapshot {
		action = "EXPORT_SNAPSHOT"
	}
	res, err := pglogrepl.CreateReplicationSlot(ctx, c.repl, c.cfg.slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Mode: pglogrepl.LogicalReplication, SnapshotAction: action})
	var pgErr *pgconn.PgError
	if err != nil {
		if errors.As(err, &pgErr) && pgErr.Code == "42710" {
			return nil // created by another start in the meantime
		}
		return fmt.Errorf("create slot: %w", err)
	}
	if !c.cfg.snapshot {
		return nil
	}
	cp, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		return err
	}
	started := time.Now()
	mark, err := c.snapshot(ctx, res.SnapshotName, cp, c.cfg.chunk, c.cfg.dieAfter)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	if err := c.sink.MarkSnapshot(mark); err != nil {
		return fmt.Errorf("mark snapshot: %w", err)
	}
	log.Printf("snapshot at %s: %d rows in %d chunks, %s", cp, mark.Rows, mark.Chunks, time.Since(started).Round(time.Millisecond))
	return nil
}
