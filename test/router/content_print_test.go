// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router_test

import (
	"strings"
	"testing"

	"hivenet_router/internal/router"
	"hivenet_router/test/contenttest"
)

// TestSSETokenMeter_NeverPrinted: the token meter holds the streamed
// completion, complete lines and the start of the next one; printed with fmt
// (by value or by pointer) it shows none of it.
func TestSSETokenMeter_NeverPrinted(t *testing.T) {
	const marker = "canary-router-58af"
	m := router.NewSSETokenMeter()
	var seen strings.Builder
	m.SetContentObserver(func(delta string) { seen.WriteString(delta) })
	_, _ = m.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"" + marker + "\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"" + marker))
	if !strings.Contains(seen.String(), marker) {
		t.Fatal("the meter read no content; the check would prove nothing")
	}
	contenttest.NeverPrinted(t, marker, map[string]any{"SSETokenMeter": *m, "*SSETokenMeter": m})
}
