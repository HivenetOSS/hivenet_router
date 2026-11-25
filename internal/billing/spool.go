// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// spool is the on-disk copy of the outage buffer: one JSON record per line,
// appended and fsynced every second while the drain fails, emptied once the
// buffer has shipped, replayed on start. Each record is written once; replay
// compacts them again.
type spool struct {
	path string

	// guarded by Gate.mu
	pending []UsageRecord
	rewrite bool // truncate before writing pending (the file was compacted)

	fmu sync.Mutex // the file
	f   *os.File
}

func openSpool(dir string) (*spool, []UsageRecord, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("billing: spool dir: %w", err)
	}
	path := filepath.Join(dir, "usage.spool")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("billing: spool: %w", err)
	}
	recs, err := readSpool(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	return &spool{path: path, f: f}, recs, nil
}

// readSpool reads every whole record; a torn last line (a crash mid-write)
// is dropped.
func readSpool(f *os.File) ([]UsageRecord, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	var out []UsageRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		var r UsageRecord
		if json.Unmarshal(sc.Bytes(), &r) == nil && r.RequestID != "" {
			out = append(out, r)
		}
	}
	if err := sc.Err(); err != nil && !errors.Is(err, bufio.ErrTooLong) {
		return nil, fmt.Errorf("billing: read spool: %w", err)
	}
	return out, nil
}

// spoolSync writes the pending records and fsyncs.
func (g *Gate) spoolSync() {
	if g.spool == nil {
		return
	}
	g.mu.Lock()
	recs, rewrite := g.spool.pending, g.spool.rewrite
	g.spool.pending, g.spool.rewrite = nil, false
	g.mu.Unlock()
	if len(recs) == 0 && !rewrite {
		return
	}
	s := g.spool
	s.fmu.Lock()
	defer s.fmu.Unlock()
	if rewrite {
		if err := s.f.Truncate(0); err != nil {
			log.Warnf("billing: spool truncate: %v", err)
		}
	}
	w := bufio.NewWriter(s.f)
	for _, r := range recs {
		b, _ := json.Marshal(r)
		_, _ = w.Write(append(b, '\n'))
	}
	err := w.Flush()
	if err == nil {
		err = s.f.Sync()
	}
	if err != nil {
		g.m.spoolErrors.Inc()
		log.Warnf("billing: spool write: %v", err)
	}
}

// spoolClear empties the file once the buffer has shipped.
func (g *Gate) spoolClear() {
	if g.spool == nil {
		return
	}
	s := g.spool
	s.fmu.Lock()
	defer s.fmu.Unlock()
	if st, err := s.f.Stat(); err == nil && st.Size() == 0 {
		return
	}
	if err := s.f.Truncate(0); err == nil {
		_ = s.f.Sync()
	}
}

func (s *spool) close() {
	s.fmu.Lock()
	defer s.fmu.Unlock()
	_ = s.f.Sync()
	s.f.Close()
}
