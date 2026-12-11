// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package provider

import (
	"testing"

	"hivenet_router/internal/contenttest"
	"hivenet_router/internal/domain"
)

// TestCarriers_NeverPrinted: the Anthropic wire types and the provider's
// HTTPError hold the prompt, the completion or the provider's echo of
// them; printed with fmt they show none of it.
func TestCarriers_NeverPrinted(t *testing.T) {
	const marker = "canary-provider-2e90"
	req := anthropicRequest{Model: "m", System: marker, Messages: []anthropicMessage{{Role: "user", Content: marker}}}
	resp := anthropicResponse{ID: "r", StopReason: "end_turn"}
	resp.Content = append(resp.Content, struct {
		Type string      `json:"type"`
		Text domain.Text `json:"text"`
	}{Type: "text", Text: domain.NewText(marker)})
	herr := &HTTPError{Provider: "anthropic", Status: 400, Body: domain.NewText("bad input: " + marker)}
	contenttest.NeverPrinted(t, marker, map[string]any{
		"anthropicRequest": req, "*anthropicRequest": &req, "anthropicMessage": req.Messages[0],
		"anthropicResponse": resp, "*anthropicResponse": &resp, "HTTPError": herr, "HTTPError value": *herr,
	})
	if herr.Error() != "anthropic: HTTP 400" {
		t.Errorf("Error() = %q", herr.Error())
	}
}
