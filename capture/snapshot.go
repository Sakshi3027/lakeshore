package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

// Backfill: a table that already has rows when capture first starts.
//
// Creating the replication slot exports a snapshot: the exact state of the database at
// the slot's consistent point. Every transaction committed before that point is in the
// snapshot, every one after it will come through the slot. So reading the tables under
// that snapshot and then streaming from the slot covers everything once, with no gap and
// no overlap, without stopping writes.
//
// The snapshot is only usable until the replication connection runs its next command, so
// it is read on the metadata connection before replication starts. Rows go to the sink as
// "snapshot" changes in chunks, then a marker records that the snapshot is complete. A
// capture that dies before the marker finds its slot without one on restart, drops it,
// and takes a fresh snapshot; a half-written snapshot is never mistaken for a whole one.

// SnapshotMark is what the sink keeps once a slot's snapshot is complete.
type SnapshotMark struct {
	Slot            string `json:"slot"`
	ConsistentPoint string `json:"consistent_point"`
	Snapshot        string `json:"snapshot"` // txid_current_snapshot(): which transactions it saw
	Rows            int    `json:"rows"`
	Chunks          int    `json:"chunks"`
	At              string `json:"at"`
}

// snapshotBase keeps chunk positions below the consistent point, where no streamed
// transaction can be, and increasing, so every sink accepts them in order.
const snapshotBase = 1 << 20

func slotExists(ctx context.Context, meta *pgconn.PgConn, slot string) (bool, error) {
	res := meta.ExecParams(ctx, "select 1 from pg_replication_slots where slot_name = $1",
		[][]byte{[]byte(slot)}, nil, nil, nil).Read()
	if res.Err != nil {
		return false, res.Err
	}
	return len(res.Rows) == 1, nil
}

func dropSlot(ctx context.Context, meta *pgconn.PgConn, slot string) error {
	return meta.ExecParams(ctx, "select pg_drop_replication_slot($1)", [][]byte{[]byte(slot)}, nil, nil, nil).Read().Err
}

func exec(ctx context.Context, conn *pgconn.PgConn, sql string) error {
	_, err := conn.Exec(ctx, sql).ReadAll()
	return err
}

func (c *capturer) snapshot(ctx context.Context, name string, cp pglogrepl.LSN, chunk int, dieAfter int) (*SnapshotMark, error) {
	if uint64(cp) <= snapshotBase {
		return nil, fmt.Errorf("consistent point %s is too low to number snapshot chunks under", cp)
	}
	if err := exec(ctx, c.meta, "begin isolation level repeatable read read only"); err != nil {
		return nil, err
	}
	defer exec(context.Background(), c.meta, "rollback") //nolint:errcheck
	if err := exec(ctx, c.meta, fmt.Sprintf("set transaction snapshot '%s'", name)); err != nil {
		return nil, fmt.Errorf("adopt snapshot: %w", err)
	}
	res := c.meta.ExecParams(ctx, "select txid_current_snapshot()::text", nil, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, res.Err
	}
	mark := &SnapshotMark{Slot: c.cfg.slot, ConsistentPoint: cp.String(), Snapshot: string(res.Rows[0][0])}

	res = c.meta.ExecParams(ctx, "select schemaname, tablename from pg_publication_tables where pubname = $1 order by 2",
		[][]byte{[]byte(c.cfg.publication)}, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, res.Err
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	next := uint64(cp) - snapshotBase
	var pending []Change
	emit := func() error {
		if len(pending) == 0 {
			return nil
		}
		next++
		t := &Txn{Xid: 0, Commit: cp.String(), End: next, CommitTime: now, Changes: pending}
		if err := c.sink.Write(t); err != nil {
			return err
		}
		if err := c.sink.Flush(); err != nil {
			return err
		}
		mark.Chunks++
		pending = nil
		if dieAfter > 0 && mark.Chunks >= dieAfter {
			return fmt.Errorf("dying after %d snapshot chunks, as asked", mark.Chunks)
		}
		return nil
	}
	for _, t := range res.Rows {
		schema, table := string(t[0]), string(t[1])
		rel, err := c.describe(ctx, schema, table)
		if err != nil {
			return nil, err
		}
		names := make([]string, len(rel.Columns))
		for i, col := range rel.Columns {
			names[i] = pgIdent(col.Name)
		}
		// A cursor inside the snapshot's transaction, so a big table streams in chunks
		// instead of being held in memory.
		q := fmt.Sprintf("declare lakeshore_snapshot no scroll cursor for select %s from %s.%s",
			strings.Join(names, ", "), pgIdent(schema), pgIdent(table))
		if err := exec(ctx, c.meta, q); err != nil {
			return nil, fmt.Errorf("read %s: %w", table, err)
		}
		for {
			got := c.meta.ExecParams(ctx, fmt.Sprintf("fetch forward %d from lakeshore_snapshot", chunk),
				nil, nil, nil, nil).Read()
			if got.Err != nil {
				return nil, fmt.Errorf("read %s: %w", table, got.Err)
			}
			if len(got.Rows) == 0 {
				break
			}
			for _, values := range got.Rows {
				row := make(map[string]any, len(rel.Columns))
				for i, v := range values {
					if v == nil {
						row[rel.Columns[i].Name] = nil
						continue
					}
					val, err := Value(rel.Columns[i].Type, string(v))
					if err != nil {
						return nil, fmt.Errorf("%s.%s: %w", table, rel.Columns[i].Name, err)
					}
					row[rel.Columns[i].Name] = val
				}
				pending = append(pending, Change{Table: table, Op: "snapshot", Key: keyOf(row, rel.Key), Row: row,
					Columns: rel.Columns})
				mark.Rows++
			}
			if err := emit(); err != nil {
				return nil, err
			}
		}
		if err := exec(ctx, c.meta, "close lakeshore_snapshot"); err != nil {
			return nil, err
		}
	}
	mark.At = now
	return mark, nil
}

// describe gives a table's columns exactly as pgoutput would send them: attribute order,
// no dropped columns. That way snapshot rows and streamed rows share a schema id.
func (c *capturer) describe(ctx context.Context, schema, table string) (*Relation, error) {
	q := fmt.Sprintf(`select attname, atttypid::int, atttypmod from pg_attribute
		where attrelid = '%s.%s'::regclass and attnum > 0 and not attisdropped and attgenerated = ''
		order by attnum`, pgIdent(schema), pgIdent(table))
	res := c.meta.ExecParams(ctx, q, nil, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, res.Err
	}
	rel := &Relation{Table: table}
	for _, r := range res.Rows {
		var typ uint32
		var mod int32
		fmt.Sscan(string(r[1]), &typ)
		fmt.Sscan(string(r[2]), &mod)
		rel.Columns = append(rel.Columns, Column{Name: string(r[0]), Type: typ, Mod: mod})
	}
	key, err := c.primaryKey(ctx, schema, table)
	if err != nil {
		return nil, err
	}
	rel.Key = key
	return rel, nil
}
