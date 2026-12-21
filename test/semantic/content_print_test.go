// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package semantic_test

import (
	"testing"

	"hivenet_router/internal/semantic"
	"hivenet_router/test/contenttest"
)

// TestCarriers_NeverPrinted: the semantic views and the features hold the
// request's text; printed with fmt (by value or by pointer), they show their
// type name only.
func TestCarriers_NeverPrinted(t *testing.T) {
	const marker = "canary-semantic-7c41"
	msg := semantic.Message{Role: "user", Text: marker}
	view := semantic.RequestView{Messages: []semantic.Message{msg}, System: marker, FirstUserText: marker, EndUser: marker}
	contenttest.NeverPrinted(t, marker, map[string]any{
		"Message": msg, "*Message": &msg, "RequestView": view, "*RequestView": &view,
	})
	// The view parsed from a real body, as the router holds it, and the
	// features extracted from it.
	v, err := semantic.ParseView([]byte(`{"model":"m","messages":[{"role":"system","content":"`+marker+`"},{"role":"user","content":"`+marker+`"}]}`), semantic.DialectOpenAI, nil)
	if err != nil {
		t.Fatal(err)
	}
	var f semantic.Features
	semantic.Structural{}.Extract(v, semantic.ExtractOptions{RecentTurns: 1}, &f)
	if f.Window() == "" {
		t.Fatal("the features hold no text; the check would prove nothing")
	}
	contenttest.NeverPrinted(t, marker, map[string]any{
		"parsed *RequestView": v, "parsed RequestView": *v, "Features": f, "*Features": &f,
	})
}
