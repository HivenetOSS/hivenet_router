// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package diskkv

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
)

// The router and its storage helper talk over two pipes: the helper reads
// requests from file descriptor 3 and writes responses to file descriptor 4.
// A frame is a 4-byte big-endian length followed by a gob-encoded message.
// Using dedicated descriptors keeps the protocol clear of anything the helper
// or a library prints to stdout or stderr.
const (
	helperReqFD  = 3
	helperRespFD = 4

	// maxFrame bounds a single message; a corrupt length cannot make either
	// side allocate without limit.
	maxFrame = 256 << 20
)

// Request operations.
const (
	opGet   = "get"
	opScan  = "scan"
	opCount = "count"
	opApply = "apply"
	opDrop  = "drop"
	opSize  = "size"
	opGC    = "gc"
	opPing  = "ping"
	opClose = "close"
)

// Response kinds: how the helper's error maps back onto the sentinel errors.
const (
	kindOK uint8 = iota
	kindNotFound
	kindNoRewrite
	kindClosed
	kindOther
	kindBusy // too many requests are stuck in the helper
	kindTooLarge
)

type request struct {
	ID       uint64
	Op       string
	Key      []byte
	Prefix   []byte
	KeysOnly bool
	Atomic   bool
	Ops      []Op
	Ratio    float64
}

type response struct {
	ID   uint64
	Kind uint8
	Msg  string
	Val  []byte
	KVs  []KV
	N    int64
	M    int64
}

func (r response) err() error {
	switch r.Kind {
	case kindOK:
		return nil
	case kindNotFound:
		return ErrNotFound
	case kindNoRewrite:
		return ErrNoRewrite
	case kindClosed:
		return ErrClosed
	case kindTooLarge:
		return ErrTooLarge
	case kindBusy:
		return fmt.Errorf("%w: storage helper busy: %s", ErrUnavailable, r.Msg)
	default:
		return errors.New(r.Msg)
	}
}

func errResponse(id uint64, err error) response {
	switch {
	case err == nil:
		return response{ID: id}
	case errors.Is(err, ErrNotFound):
		return response{ID: id, Kind: kindNotFound}
	case errors.Is(err, ErrNoRewrite):
		return response{ID: id, Kind: kindNoRewrite}
	case errors.Is(err, ErrTooLarge):
		return response{ID: id, Kind: kindTooLarge}
	case errors.Is(err, ErrClosed):
		return response{ID: id, Kind: kindClosed}
	default:
		return response{ID: id, Kind: kindOther, Msg: err.Error()}
	}
}

// encodeFrame returns the length-prefixed gob encoding of v.
func encodeFrame(v any) ([]byte, error) {
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(v); err != nil {
		return nil, err
	}
	if body.Len() > maxFrame {
		return nil, fmt.Errorf("diskkv: message of %d bytes exceeds the %d byte limit", body.Len(), maxFrame)
	}
	out := make([]byte, 4+body.Len())
	binary.BigEndian.PutUint32(out, uint32(body.Len()))
	copy(out[4:], body.Bytes())
	return out, nil
}

// readFrame reads one frame body.
func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > maxFrame {
		return nil, fmt.Errorf("diskkv: frame of %d bytes exceeds the %d byte limit", n, maxFrame)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return body, nil
}

func decodeFrame(body []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(body)).Decode(v)
}
