package main

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pglogrepl"
)

// Postgres type OIDs the shop uses. Anything else is passed through as text.
const (
	oidBool        = 16
	oidInt8        = 20
	oidInt2        = 21
	oidInt4        = 23
	oidText        = 25
	oidJSON        = 114
	oidBpchar      = 1042
	oidVarchar     = 1043
	oidTimestamp   = 1114
	oidTimestamptz = 1184
	oidNumeric     = 1700
	oidUUID        = 2950
	oidJSONB       = 3802
)

// Relation is what pgoutput tells us about a table before its first change, and again
// after every schema change. Each change carries the columns it was decoded with.
type Relation struct {
	ID      uint32
	Table   string
	Columns []Column
	Key     []string
}

type Column struct {
	Name string `json:"name"`
	Type uint32 `json:"type"`
	Mod  int32  `json:"mod"`
}

func relationFrom(m *pglogrepl.RelationMessage) *Relation {
	r := &Relation{ID: m.RelationID, Table: m.RelationName}
	for _, c := range m.Columns {
		r.Columns = append(r.Columns, Column{Name: c.Name, Type: c.DataType, Mod: c.TypeModifier})
		if c.Flags&1 == 1 {
			r.Key = append(r.Key, c.Name)
		}
	}
	return r
}

// Unchanged marks a large value Postgres didn't resend because the statement didn't touch it.
var Unchanged = map[string]bool{"$unchanged": true}

// Row turns tuple data into the same JSON shape the truth log uses.
func (r *Relation) Row(t *pglogrepl.TupleData) (map[string]any, error) {
	if t == nil {
		return nil, nil
	}
	if len(t.Columns) != len(r.Columns) {
		return nil, fmt.Errorf("%s: tuple has %d columns, relation has %d", r.Table, len(t.Columns), len(r.Columns))
	}
	row := make(map[string]any, len(t.Columns))
	for i, col := range t.Columns {
		c := r.Columns[i]
		switch col.DataType {
		case pglogrepl.TupleDataTypeNull:
			row[c.Name] = nil
		case pglogrepl.TupleDataTypeToast:
			row[c.Name] = Unchanged
		case pglogrepl.TupleDataTypeText:
			v, err := Value(c.Type, string(col.Data))
			if err != nil {
				return nil, fmt.Errorf("%s.%s: %w", r.Table, c.Name, err)
			}
			row[c.Name] = v
		default:
			return nil, fmt.Errorf("%s.%s: unexpected tuple data type %q", r.Table, c.Name, col.DataType)
		}
	}
	return row, nil
}

// Value converts pgoutput's text form of one value. Money stays a decimal string,
// timestamps become UTC instants, JSON stays exactly as Postgres wrote it.
func Value(oid uint32, text string) (any, error) {
	switch oid {
	case oidBool:
		return text == "t", nil
	case oidInt2, oidInt4, oidInt8:
		return strconv.ParseInt(text, 10, 64)
	case oidNumeric:
		return map[string]string{"$dec": text}, nil
	case oidTimestamptz:
		t, err := time.Parse("2006-01-02 15:04:05.999999999Z07", text)
		if err != nil {
			// Offsets with minutes, like +05:30, come back as +05:30.
			if t, err = time.Parse("2006-01-02 15:04:05.999999999Z07:00", text); err != nil {
				return nil, err
			}
		}
		return map[string]string{"$ts": t.UTC().Format("2006-01-02T15:04:05.999999Z07:00")}, nil
	case oidJSON, oidJSONB:
		if !json.Valid([]byte(text)) {
			return nil, fmt.Errorf("invalid json from postgres")
		}
		return json.RawMessage(text), nil
	default:
		return text, nil
	}
}

// fill replaces unchanged markers in the new row with the old row's values. With replica
// identity full the old row usually has them; whatever it doesn't stays marked for the
// lake writer, which knows the current value.
func fill(row, old map[string]any) {
	for k, v := range row {
		if m, ok := v.(map[string]bool); ok && m["$unchanged"] {
			if ov, ok := old[k]; ok {
				if om, ok := ov.(map[string]bool); !ok || !om["$unchanged"] {
					row[k] = ov
				}
			}
		}
	}
}

func keyOf(row map[string]any, cols []string) map[string]any {
	key := make(map[string]any, len(cols))
	for _, c := range cols {
		key[c] = row[c]
	}
	return key
}
