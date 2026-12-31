package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

// Change is one row change, in the order it happened inside its transaction.
type Change struct {
	Table   string         `json:"table"`
	Op      string         `json:"op"`
	Key     map[string]any `json:"key"`
	Row     map[string]any `json:"row"`
	Before  map[string]any `json:"before,omitempty"`
	Columns []Column       `json:"columns"`
}

// Txn is a committed source transaction. End is the WAL position just past its commit
// record: once a sink has made a transaction durable, End is what we confirm to Postgres.
type Txn struct {
	Xid        uint32   `json:"xid"`
	Commit     string   `json:"commit_lsn"`
	End        uint64   `json:"end"`
	CommitTime string   `json:"commit_time"`
	Changes    []Change `json:"changes"`
}

// Sink is where captured transactions go. Last is the End of the newest durable one;
// Postgres is only ever told we're done up to Last.
type Sink interface {
	Write(t *Txn) error
	Flush() error
	Last() uint64
	Close() error
	// SnapshotDone says whether this slot's initial snapshot fully reached the sink.
	SnapshotDone(slot string) (bool, error)
	// MarkSnapshot records that it did. Called only after every snapshot row is durable.
	MarkSnapshot(m *SnapshotMark) error
}

// FileSink writes one transaction per line. It's the sink capture is tested against
// before Kafka exists, and the simplest way to see what capture produces.
type FileSink struct {
	f       *os.File
	w       *bufio.Writer
	durable uint64
	written uint64
	marks   map[string]bool
}

func OpenFileSink(path string) (*FileSink, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	last, keep, marks, err := scanTail(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	// A crash mid-write leaves a torn last line. Cut it off; Postgres will resend it.
	if err := f.Truncate(keep); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := f.Seek(keep, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return &FileSink{f: f, w: bufio.NewWriterSize(f, 1<<20), durable: last, written: last, marks: marks}, nil
}

func scanTail(f *os.File) (last uint64, keep int64, marks map[string]bool, err error) {
	r := bufio.NewReaderSize(f, 1<<20)
	marks = map[string]bool{}
	var off int64
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			var t struct {
				End          uint64        `json:"end"`
				SnapshotDone *SnapshotMark `json:"snapshot_done"`
			}
			if json.Unmarshal(bytes.TrimSpace(line), &t) == nil {
				if t.End > last {
					last = t.End
				}
				if t.SnapshotDone != nil {
					marks[t.SnapshotDone.Slot] = true
				}
			}
			off += int64(len(line))
		}
		if err == io.EOF {
			return last, off, marks, nil
		}
		if err != nil {
			return 0, 0, nil, err
		}
	}
}

func (s *FileSink) SnapshotDone(slot string) (bool, error) { return s.marks[slot], nil }

func (s *FileSink) MarkSnapshot(m *SnapshotMark) error {
	b, err := json.Marshal(map[string]any{"snapshot_done": m})
	if err != nil {
		return err
	}
	if _, err := s.w.Write(append(b, '\n')); err != nil {
		return err
	}
	s.marks[m.Slot] = true
	return s.Flush()
}

func (s *FileSink) Write(t *Txn) error {
	if t.End <= s.written {
		return fmt.Errorf("transaction ending at %d is not after %d", t.End, s.written)
	}
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	if _, err := s.w.Write(append(b, '\n')); err != nil {
		return err
	}
	s.written = t.End
	return nil
}

func (s *FileSink) Flush() error {
	if err := s.w.Flush(); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.durable = s.written
	return nil
}

func (s *FileSink) Last() uint64 { return s.durable }

func (s *FileSink) Close() error {
	if err := s.Flush(); err != nil {
		s.f.Close()
		return err
	}
	return s.f.Close()
}
