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
