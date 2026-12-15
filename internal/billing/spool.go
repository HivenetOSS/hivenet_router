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
	"regexp"
	"sync"
	"syscall"
)

// spool is the on-disk copy of the outage buffer: one JSON record per line,
// appended and fsynced every second while the drain fails, emptied once the
// buffer has shipped, replayed on start. Each record is written once; replay
// compacts them again. The file is named after the router id and locked, so
// routers sharing a directory never touch each other's records.
type spool struct {
	path string

	// guarded by Gate.mu
	pending []UsageRecord
	rewrite bool                // replace the file with pending (it was compacted)
	dropped map[string]struct{} // request ids discarded since the last write
	lines   int                 // records in the file (appends since the last rewrite)

	fmu sync.Mutex // the file
	f   *os.File
}

var unsafeName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

func openSpool(dir, routerID string) (*spool, []UsageRecord, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("billing: spool dir: %w", err)
	}
	path := filepath.Join(dir, "usage-"+unsafeName.ReplaceAllString(routerID, "_")+".spool")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("billing: spool: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, nil, fmt.Errorf("billing: spool %s is held by another router process (same router id?): %w", path, err)
		}
		return nil, nil, fmt.Errorf("billing: lock spool %s: %w", path, err)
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

// dropLocked forgets request id: its pending records are removed, and the
// next write compacts the file without it. Safe on a nil spool.
func (s *spool) dropLocked(id string, buffered bool) {
	if s == nil {
		return
	}
	kept := s.pending[:0]
	for _, r := range s.pending {
		if r.RequestID != id {
			kept = append(kept, r)
		}
	}
	found := len(kept) != len(s.pending) || buffered
	s.pending = kept
	if !found {
		// Never in the buffer or the spool file this outage: nothing to forget.
		return
	}
	if s.dropped == nil {
		s.dropped = map[string]struct{}{}
	}
	s.dropped[id] = struct{}{}
}

// spoolSync writes the pending records and fsyncs. A rewrite (after replay,
// or when records were dropped) replaces the file atomically with the whole
// outage buffer.
func (g *Gate) spoolSync() {
	if g.spool == nil {
		return
	}
	s := g.spool
	// fmu is held across the snapshot and the write, so two syncs never
	// interleave: an append cannot land in a file a rewrite is replacing.
	s.fmu.Lock()
	defer s.fmu.Unlock()
	g.mu.Lock()
	// Compact once the file holds more than twice the buffer cap: every
	// running update is appended, so a long outage would otherwise grow it
	// without bound (and replay reads it into memory).
	if s.lines+len(s.pending) > 2*g.cfg.SpoolMaxRecords {
		s.rewrite = true
	}
	recs, rewrite := s.pending, s.rewrite || len(s.dropped) > 0
	if rewrite {
		recs = make([]UsageRecord, 0, len(g.buf))
		for _, r := range g.buf {
			recs = append(recs, r)
		}
	}
	dropped := s.dropped
	prevPending := s.pending
	s.pending, s.rewrite, s.dropped = nil, false, nil
	g.mu.Unlock()
	if len(recs) == 0 && !rewrite {
		return
	}
	var err error
	if rewrite {
		err = s.replaceLocked(recs)
	} else {
		err = writeRecords(s.f, recs)
	}
	if err == nil {
		g.mu.Lock()
		if rewrite {
			s.lines = len(recs)
		} else {
			s.lines += len(recs)
		}
		g.mu.Unlock()
	}
	if err != nil {
		g.m.spoolErrors.Inc()
		log.Warnf("billing: spool write: %v", err)
		// Keep what did not reach the disk: the next sync writes it (a
		// compacted rewrite carries the whole buffer, so it is safe to retry).
		g.mu.Lock()
		s.rewrite = true
		if !rewrite {
			s.pending = append(prevPending, s.pending...)
		}
		for id := range dropped {
			if s.dropped == nil {
				s.dropped = map[string]struct{}{}
			}
			s.dropped[id] = struct{}{}
		}
		g.mu.Unlock()
	}
}

func writeRecords(f *os.File, recs []UsageRecord) error {
	w := bufio.NewWriter(f)
	for _, r := range recs {
		b, _ := json.Marshal(r)
		_, _ = w.Write(append(b, '\n'))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

// replaceLocked writes recs to a temp file, fsyncs it and renames it over the
// spool, so a crash leaves either the old file or the new one, never a
// truncated one. The lock moves to the new file.
func (s *spool) replaceLocked(recs []UsageRecord) error {
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return err
	}
	if err := writeRecords(f, recs); err != nil {
		f.Close()
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		f.Close()
		return err
	}
	if d, err := os.Open(filepath.Dir(s.path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
	s.f.Close()
	s.f = f
	return nil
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
		g.mu.Lock()
		s.lines = 0
		g.mu.Unlock()
	}
}

func (s *spool) close() {
	s.fmu.Lock()
	defer s.fmu.Unlock()
	_ = s.f.Sync()
	s.f.Close()
}
