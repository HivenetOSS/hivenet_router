// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"encoding/json"
	"io"
	"testing"

	"hivenet_router/internal/contenttest"
	"hivenet_router/internal/domain"
)

// TestCarriers_NeverPrinted: the tokenize payload, the stream line filter
// and a backend error hold the prompt or the completion; printed with fmt
// (by value or by pointer) they show none of it.
func TestCarriers_NeverPrinted(t *testing.T) {
	const marker = "canary-agent-91d3"
	raw := json.RawMessage(`[{"role":"user","content":"` + marker + `"}]`)
	parts := chatParts{Messages: raw, Tools: raw}
	w := tokenFieldWriter{dst: io.Discard, buf: []byte("data: {\"text\":\"" + marker)}
	be := &BackendError{HTTPStatus: 400, Body: domain.NewContent([]byte("bad input: " + marker))}
	contenttest.NeverPrinted(t, marker, map[string]any{
		"chatParts": parts, "*chatParts": &parts, "tokenFieldWriter": w, "*tokenFieldWriter": &w,
		"BackendError": be, "BackendError value": *be,
	})
}
