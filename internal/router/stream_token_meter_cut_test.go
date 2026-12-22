// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"strings"
	"testing"
)

// A cut Anthropic stream has message_start's prompt count but never its final
// output count; the delivered text must still be billed.
func TestSSETokenMeterCutAnthropicStreamBillsDeliveredText(t *testing.T) {
	start := `data: {"type":"message_start","message":{"usage":{"input_tokens":61,"output_tokens":1}}}` + "\n\n"
	delta := `data: {"type":"content_block_delta","delta":{"text":"` + strings.Repeat("a", 400) + `"}}` + "\n\n"

	cut := NewSSETokenMeter()
	_, _ = cut.Write([]byte(start + delta))
	if p, c := cut.Tokens(nil); p != 61 || c < 100 {
		t.Errorf("cut stream: prompt %d completion %d, want 61 and >=100", p, c)
	}

	done := NewSSETokenMeter()
	_, _ = done.Write([]byte(start + delta + `data: {"type":"message_delta","usage":{"output_tokens":7}}` + "\n\n" + `data: {"type":"message_stop"}` + "\n\n"))
	if p, c := done.Tokens(nil); p != 61 || c != 7 {
		t.Errorf("complete stream: prompt %d completion %d, want 61 7", p, c)
	}
}
