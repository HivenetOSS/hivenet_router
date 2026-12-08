// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"io"
	"testing"

	"hivenet_router/internal/contenttest"
)

// TestCarriers_NeverPrinted: the stream line buffer and the token meter
// hold the streamed completion; printed with fmt (by value or by pointer)
// they show none of it.
func TestCarriers_NeverPrinted(t *testing.T) {
	const marker = "canary-router-58af"
	lw := lineWriter{w: io.Discard, held: []byte("data: {\"content\":\"" + marker)}
	m := NewSSETokenMeter()
	_, _ = m.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"" + marker + "\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"" + marker))
	if m.content.Len() == 0 || m.buf.Len() == 0 {
		t.Fatal("the meter holds no content; the check would prove nothing")
	}
	contenttest.NeverPrinted(t, marker, map[string]any{
		"lineWriter": lw, "*lineWriter": &lw, "SSETokenMeter": *m, "*SSETokenMeter": m,
	})
}
