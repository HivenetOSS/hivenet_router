// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package semantic

import (
	"encoding/json"
	"testing"

	"hivenet_router/internal/contenttest"
)

// TestCarriers_NeverPrinted: the semantic views and the features hold the
// request's text; printed with fmt (by value or by pointer), they show their
// type name only.
func TestCarriers_NeverPrinted(t *testing.T) {
	const marker = "canary-semantic-7c41"
	raw := json.RawMessage(`"` + marker + `"`)
	msg := Message{Role: "user", Text: marker}
	view := RequestView{Messages: []Message{msg}, System: marker, FirstUserText: marker, EndUser: marker}
	req := rawRequest{Messages: []rawMessage{{Role: "user", Content: raw}}, System: raw, Tools: raw, User: raw, Metadata: raw}
	part := rawPart{Type: "text", Text: marker, Content: raw}
	pc := parsedContent{text: marker}
	f := Features{window: marker}
	f.Set("turns", 1)
	contenttest.NeverPrinted(t, marker, map[string]any{
		"Message": msg, "*Message": &msg, "RequestView": view, "*RequestView": &view,
		"rawRequest": req, "rawMessage": req.Messages[0], "rawPart": part, "parsedContent": pc,
		"Features": f, "*Features": &f,
	})
	// The view parsed from a real body, as the router holds it.
	v, err := ParseView([]byte(`{"model":"m","messages":[{"role":"system","content":"`+marker+`"},{"role":"user","content":"`+marker+`"}]}`), DialectOpenAI, nil)
	if err != nil {
		t.Fatal(err)
	}
	contenttest.NeverPrinted(t, marker, map[string]any{"parsed *RequestView": v, "parsed RequestView": *v})
}
