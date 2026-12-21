// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package diskkv

import (
	"context"
	"errors"
	"fmt"

	badger "github.com/dgraph-io/badger/v4"
)

// LocalOptions configures a Local store.
type LocalOptions struct {
	// Path is the BadgerDB directory.
	Path string
	// SyncWrites fsyncs every write before it is acknowledged.
	SyncWrites bool
}

// Local runs BadgerDB inside the calling process. It is what the storage
// helper process serves, and what tests and the "inline" isolation mode use.
// Inside the router process a Local store has the failure mode described in
// the package comment; production uses Remote.
type Local struct {
	db *badger.DB
}

// OpenLocal opens (creating if needed) the BadgerDB at opts.Path.
func OpenLocal(opts LocalOptions) (*Local, error) {
	bo := badger.DefaultOptions(opts.Path).WithLogger(nil)
	if opts.SyncWrites {
		bo = bo.WithSyncWrites(true)
	}
	db, err := badger.Open(bo)
	if err != nil {
		return nil, fmt.Errorf("open BadgerDB at %s: %w", opts.Path, err)
	}
	return &Local{db: db}, nil
}

func mapErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, badger.ErrKeyNotFound):
		return ErrNotFound
	case errors.Is(err, badger.ErrNoRewrite):
		return ErrNoRewrite
	case errors.Is(err, badger.ErrTxnTooBig):
		return ErrTooLarge
	case errors.Is(err, badger.ErrDBClosed):
		return ErrClosed
	default:
		return err
	}
}

// Get implements Store.
func (l *Local) Get(_ context.Context, key []byte) ([]byte, error) {
	var out []byte
	err := l.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		out, err = item.ValueCopy(nil)
		return err
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return out, nil
}

// Scan implements Store.
func (l *Local) Scan(_ context.Context, prefix []byte, keysOnly bool) ([]KV, error) {
	var out []KV
	err := l.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.IteratorOptions{PrefetchValues: !keysOnly, PrefetchSize: 256, Prefix: prefix})
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			kv := KV{Key: it.Item().KeyCopy(nil)}
			if !keysOnly {
				v, err := it.Item().ValueCopy(nil)
				if err != nil {
					return err
				}
				kv.Value = v
			}
			out = append(out, kv)
		}
		return nil
	})
	return out, mapErr(err)
}

// Count implements Store.
func (l *Local) Count(_ context.Context, prefix []byte) (int64, error) {
	var n int64
	err := l.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.IteratorOptions{PrefetchValues: false, Prefix: prefix})
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			n++
		}
		return nil
	})
	return n, mapErr(err)
}

// Apply implements Store.
func (l *Local) Apply(_ context.Context, ops []Op, atomic bool) error {
	if len(ops) == 0 {
		return nil
	}
	if atomic {
		return mapErr(l.db.Update(func(txn *badger.Txn) error {
			for _, op := range ops {
				if op.Delete {
					if err := txn.Delete(op.Key); err != nil {
						return err
					}
					continue
				}
				e := badger.NewEntry(op.Key, op.Value)
				if op.TTL > 0 {
					e = e.WithTTL(op.TTL)
				}
				if err := txn.SetEntry(e); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	wb := l.db.NewWriteBatch()
	for _, op := range ops {
		var err error
		if op.Delete {
			err = wb.Delete(op.Key)
		} else {
			e := badger.NewEntry(op.Key, op.Value)
			if op.TTL > 0 {
				e = e.WithTTL(op.TTL)
			}
			err = wb.SetEntry(e)
		}
		if err != nil {
			wb.Cancel()
			return mapErr(err)
		}
	}
	return mapErr(wb.Flush())
}

// DropPrefix implements Store.
func (l *Local) DropPrefix(_ context.Context, prefix []byte) error {
	return mapErr(l.db.DropPrefix(prefix))
}

// Size implements Store.
func (l *Local) Size(_ context.Context) (int64, int64, error) {
	lsm, vlog := l.db.Size()
	return lsm, vlog, nil
}

// RunGC implements Store.
func (l *Local) RunGC(_ context.Context, discardRatio float64) error {
	return mapErr(l.db.RunValueLogGC(discardRatio))
}

// SyncWrites reports whether the open database fsyncs every write.
func (l *Local) SyncWrites() bool { return l.db.Opts().SyncWrites }

// Close implements Store.
func (l *Local) Close() error { return mapErr(l.db.Close()) }
