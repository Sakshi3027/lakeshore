package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pglogrepl"
)

func TestValues(t *testing.T) {
	cases := []struct {
		oid  uint32
		in   string
		want string
	}{
		{oidInt8, "42", `42`},
		{oidBool, "t", `true`},
		{oidNumeric, "9999999999.99", `{"$dec":"9999999999.99"}`},
		{oidTimestamptz, "2026-03-01 04:00:00.123456+00", `{"$ts":"2026-03-01T04:00:00.123456Z"}`},
		{oidTimestamptz, "2026-03-01 04:00:00+00", `{"$ts":"2026-03-01T04:00:00Z"}`},
		{oidTimestamptz, "2026-03-01 09:30:00+05:30", `{"$ts":"2026-03-01T04:00:00Z"}`},
		{oidJSONB, `{"city": "São Paulo", "lines": ["1 Main St"]}`, `{"city":"São Paulo","lines":["1 Main St"]}`},
		{oidUUID, "00000000-0000-4000-8000-000000000001", `"00000000-0000-4000-8000-000000000001"`},
		{oidBpchar, "USD", `"USD"`},
	}
	for _, c := range cases {
		v, err := Value(c.oid, c.in)
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		got, _ := json.Marshal(v)
		if string(got) != c.want {
			t.Errorf("%s: got %s want %s", c.in, got, c.want)
		}
	}
	if _, err := Value(oidJSONB, "{not json"); err == nil {
		t.Error("bad json accepted")
	}
}

func TestRowAndUnchanged(t *testing.T) {
	rel := &Relation{Table: "orders", Key: []string{"id"}, Columns: []Column{
		{Name: "id", Type: oidUUID}, {Name: "status", Type: oidText}, {Name: "notes", Type: oidText}}}
	old, err := rel.Row(&pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{DataType: 't', Data: []byte("a")}, {DataType: 't', Data: []byte("placed")}, {DataType: 't', Data: []byte("long")}}})
	if err != nil {
		t.Fatal(err)
	}
	row, err := rel.Row(&pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{DataType: 't', Data: []byte("a")}, {DataType: 't', Data: []byte("paid")}, {DataType: 'u'}}})
	if err != nil {
		t.Fatal(err)
	}
	fill(row, old)
	if row["notes"] != "long" || row["status"] != "paid" {
		t.Fatalf("unchanged value not filled from the old row: %v", row)
	}
	row2, _ := rel.Row(&pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{
		{DataType: 't', Data: []byte("a")}, {DataType: 'n'}, {DataType: 'u'}}})
	fill(row2, nil)
	if m, ok := row2["notes"].(map[string]bool); !ok || !m["$unchanged"] || row2["status"] != nil {
		t.Fatalf("without an old row the marker must stay: %v", row2)
	}
	if _, err := rel.Row(&pglogrepl.TupleData{Columns: []*pglogrepl.TupleDataColumn{{DataType: 't'}}}); err == nil {
		t.Fatal("short tuple accepted")
	}
}

func TestFileSinkResumesAfterTornWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "changes.jsonl")
	s, err := OpenFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, end := range []uint64{100, 200} {
		if err := s.Write(&Txn{End: end}); err != nil {
			t.Fatal(err)
		}
	}
	if s.Last() != 0 {
		t.Fatal("Last moved before flush")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	f.WriteString(`{"end":300,"chang`)
	f.Close()

	s, err = OpenFileSink(path)
	if err != nil {
		t.Fatal(err)
	}
	if s.Last() != 200 {
		t.Fatalf("resumed at %d, want 200", s.Last())
	}
	if err := s.Write(&Txn{End: 150}); err == nil {
		t.Fatal("went backwards")
	}
	if err := s.Write(&Txn{End: 300}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	b, _ := os.ReadFile(path)
	if n := len(splitLines(b)); n != 3 {
		t.Fatalf("%d lines, want 3:\n%s", n, b)
	}
}

func splitLines(b []byte) []string {
	var out []string
	start := 0
	for i, c := range b {
		if c == '\n' {
			out = append(out, string(b[start:i]))
			start = i + 1
		}
	}
	return out
}

func TestSplitRekeyAndCounts(t *testing.T) {
	cols := []Column{{Name: "id", Type: oidInt8}, {Name: "amount", Type: oidNumeric}}
	txn := &Txn{End: 10, Changes: []Change{
		{Table: "payments", Op: "update", Key: map[string]any{"id": int64(1)},
			Row: map[string]any{"id": int64(9), "amount": "5"}, Before: map[string]any{"id": int64(1), "amount": "5"}, Columns: cols},
		{Table: "payments", Op: "update", Key: map[string]any{"id": int64(9)},
			Row: map[string]any{"id": int64(9), "amount": "6"}, Columns: cols},
	}}
	msgs := Split(txn)
	if len(msgs) != 3 {
		t.Fatalf("%d messages, want 3", len(msgs))
	}
	if msgs[0].Op != "delete" || msgs[0].Key["id"] != int64(1) || msgs[1].Op != "insert" || msgs[1].Key["id"] != int64(9) {
		t.Fatalf("rekey not split into delete old + insert new: %+v", msgs[:2])
	}
	if msgs[0].Seq != 0 || msgs[1].Seq != 0 || msgs[1].Part != 1 || msgs[2].Seq != 1 {
		t.Fatal("positions wrong")
	}
	for _, m := range msgs {
		if m.Count != 3 || m.End != 10 {
			t.Fatal("every message must carry the transaction's size and end")
		}
	}
	if string(stableKey(map[string]any{"b": 2, "a": 1})) != "[1,2]" {
		t.Fatal("key encoding must not depend on map order")
	}
	if SchemaID("payments", cols) == SchemaID("payments", cols[:1]) {
		t.Fatal("schema id must change with the columns")
	}
}

func TestFileSinkRemembersCompletedSnapshots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "changes.jsonl")
	s, _ := OpenFileSink(path)
	if done, _ := s.SnapshotDone("a"); done {
		t.Fatal("no snapshot yet")
	}
	s.Write(&Txn{End: 10, Changes: []Change{{Table: "orders", Op: "snapshot"}}})
	s.Flush()
	if err := s.MarkSnapshot(&SnapshotMark{Slot: "a", ConsistentPoint: "0/A"}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, _ = OpenFileSink(path)
	if done, _ := s.SnapshotDone("a"); !done {
		t.Fatal("marker lost across a restart")
	}
	if done, _ := s.SnapshotDone("b"); done {
		t.Fatal("marker is per slot")
	}
	if s.Last() != 10 {
		t.Fatalf("Last %d, want 10", s.Last())
	}
}
