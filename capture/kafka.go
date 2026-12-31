package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Message is one row change on its table's topic. The transaction fields let a reader
// put transactions back together across topics: every message of a transaction has the
// same End and Count, and Seq says where it sits inside the transaction.
type Message struct {
	Xid        uint32         `json:"xid"`
	Commit     string         `json:"commit_lsn"`
	End        uint64         `json:"end"`
	CommitTime string         `json:"commit_time"`
	Seq        int            `json:"seq"`
	Part       int            `json:"part,omitempty"`
	Count      int            `json:"count"`
	Table      string         `json:"table"`
	Op         string         `json:"op"`
	Rekey      bool           `json:"rekey,omitempty"`
	Key        map[string]any `json:"key"`
	Row        map[string]any `json:"row"`
	Before     map[string]any `json:"before,omitempty"`
	Schema     string         `json:"schema"`
}

// KafkaSink sends each change to <prefix>.<table>, keyed by primary key so every change to
// a row lands on one partition in order. A primary key change goes out as a delete on the
// old key and an insert on the new one, so both partitions hear about it.
//
// Delivery into Kafka is at least once: after a crash Postgres resends from the last
// confirmed position, and some of those changes may already be in Kafka. Every message
// carries (end, seq, part), which is unique, so readers drop the repeats. Resuming from
// the newest position found in Kafka instead would be wrong: a crash in the middle of a
// batch can leave half a transaction there, and skipping past it would lose the rest.
type KafkaSink struct {
	client     *kgo.Client
	prefix     string
	partitions int32
	pending    []*kgo.Record
	written    uint64
	durable    uint64
	topics     map[string]bool
	schemas    map[string]bool
	timeout    time.Duration
	brokers    []string
}

func OpenKafkaSink(ctx context.Context, brokers, prefix string, partitions int32, timeout time.Duration) (*KafkaSink, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()), // idempotent producer: retries can't reorder or repeat
		kgo.ProducerLinger(0),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerBatchMaxBytes(16<<20),
		kgo.MaxBufferedRecords(1<<20),
	)
	if err != nil {
		return nil, err
	}
	s := &KafkaSink{client: client, prefix: prefix, partitions: partitions, topics: map[string]bool{},
		schemas: map[string]bool{}, timeout: timeout, brokers: strings.Split(brokers, ",")}
	if err := s.ensure(ctx, s.schemaTopic(), 1, map[string]*string{"cleanup.policy": ptr("compact")}); err != nil {
		client.Close()
		return nil, err
	}
	return s, nil
}

func ptr(s string) *string { return &s }

func (s *KafkaSink) topic(table string) string { return s.prefix + "." + table }
func (s *KafkaSink) schemaTopic() string       { return s.prefix + "._schemas" }

func (s *KafkaSink) ensure(ctx context.Context, topic string, partitions int32, cfg map[string]*string) error {
	if s.topics[topic] {
		return nil
	}
	adm := kadm.NewClient(s.client)
	res, err := adm.CreateTopic(ctx, partitions, 1, cfg, topic)
	if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	if res.Err != nil && !errors.Is(res.Err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, res.Err)
	}
	s.topics[topic] = true
	return nil
}

// SchemaID names a table's shape. A new id appears whenever a column is added, renamed
// or retyped, and the columns behind it are kept on a compacted topic.
func SchemaID(table string, cols []Column) string {
	h := fnv.New64a()
	h.Write([]byte(table))
	for _, c := range cols {
		fmt.Fprintf(h, "|%s:%d:%d", c.Name, c.Type, c.Mod)
	}
	return fmt.Sprintf("%s-%016x", table, h.Sum64())
}

func stableKey(key map[string]any) []byte {
	names := make([]string, 0, len(key))
	for k := range key {
		names = append(names, k)
	}
	sort.Strings(names)
	parts := make([]any, 0, len(names))
	for _, n := range names {
		parts = append(parts, key[n])
	}
	b, _ := json.Marshal(parts)
	return b
}

// Split turns a transaction into the messages that go to Kafka.
func Split(t *Txn) []Message {
	var out []Message
	for i, ch := range t.Changes {
		base := Message{Xid: t.Xid, Commit: t.Commit, End: t.End, CommitTime: t.CommitTime, Seq: i,
			Table: ch.Table, Op: ch.Op, Key: ch.Key, Row: ch.Row, Before: ch.Before,
			Schema: SchemaID(ch.Table, ch.Columns)}
		newKey := keyOf(ch.Row, keysOf(ch.Key))
		if ch.Op == "update" && string(stableKey(newKey)) != string(stableKey(ch.Key)) {
			del := base
			del.Op, del.Rekey, del.Row, del.Before = "delete", true, ch.Before, nil
			ins := base
			ins.Op, ins.Rekey, ins.Part, ins.Key, ins.Before = "insert", true, 1, newKey, nil
			out = append(out, del, ins)
			continue
		}
		out = append(out, base)
	}
	for i := range out {
		out[i].Count = len(out)
	}
	return out
}

func keysOf(m map[string]any) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func (s *KafkaSink) Write(t *Txn) error {
	if t.End <= s.written {
		return fmt.Errorf("transaction ending at %d is not after %d", t.End, s.written)
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	for _, ch := range t.Changes {
		id := SchemaID(ch.Table, ch.Columns)
		if s.schemas[id] {
			continue
		}
		if err := s.ensure(ctx, s.topic(ch.Table), s.partitions, nil); err != nil {
			return err
		}
		b, _ := json.Marshal(map[string]any{"table": ch.Table, "columns": ch.Columns})
		s.pending = append(s.pending, &kgo.Record{Topic: s.schemaTopic(), Key: []byte(id), Value: b})
		s.schemas[id] = true
	}
	for _, m := range Split(t) {
		b, err := json.Marshal(m)
		if err != nil {
			return err
		}
		s.pending = append(s.pending, &kgo.Record{Topic: s.topic(m.Table), Key: stableKey(m.Key), Value: b})
	}
	s.written = t.End
	return nil
}

// Flush returns once Kafka has acknowledged every pending message. Only then does the
// position move, and only then is it confirmed to Postgres.
func (s *KafkaSink) Flush() error {
	if len(s.pending) == 0 {
		s.durable = s.written
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.client.ProduceSync(ctx, s.pending...).FirstErr(); err != nil {
		return fmt.Errorf("kafka: %w", err)
	}
	s.pending = s.pending[:0]
	s.durable = s.written
	return nil
}

func (s *KafkaSink) Last() uint64 { return s.durable }

func (s *KafkaSink) markTopic() string { return s.prefix + "._capture" }

// SnapshotDone reads the compacted marker topic for this slot's key.
func (s *KafkaSink) SnapshotDone(slot string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.ensure(ctx, s.markTopic(), 1, map[string]*string{"cleanup.policy": ptr("compact")}); err != nil {
		return false, err
	}
	ends, err := kadm.NewClient(s.client).ListEndOffsets(ctx, s.markTopic())
	if err != nil {
		return false, err
	}
	end, ok := ends.Lookup(s.markTopic(), 0)
	if !ok || end.Err != nil || end.Offset == 0 {
		return false, nil
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(s.brokers...), kgo.ConsumeTopics(s.markTopic()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return false, err
	}
	defer reader.Close()
	found, seen := false, int64(0)
	for seen < end.Offset {
		fetches := reader.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return false, err
		}
		fetches.EachRecord(func(r *kgo.Record) {
			seen = r.Offset + 1
			if string(r.Key) == slot {
				found = len(r.Value) > 0
			}
		})
	}
	return found, nil
}

func (s *KafkaSink) MarkSnapshot(m *SnapshotMark) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if err := s.ensure(ctx, s.markTopic(), 1, map[string]*string{"cleanup.policy": ptr("compact")}); err != nil {
		return err
	}
	return s.client.ProduceSync(ctx, &kgo.Record{Topic: s.markTopic(), Key: []byte(m.Slot), Value: b}).FirstErr()
}

func (s *KafkaSink) Close() error {
	err := s.Flush()
	s.client.Close()
	return err
}
