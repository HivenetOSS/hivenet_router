// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package logger

import (
	"testing"

	golog "github.com/ipfs/go-log/v2"

	bounded "hivenet_router/internal/logging"
)

// TestSetupBoundsGoLogAndStdlib pins the wiring: after Setup, go-log writes
// through the bounded zap sink and both go-log and the stdlib log are
// registered for the hivenet_log_* metrics.
func TestSetupBoundsGoLogAndStdlib(t *testing.T) {
	Setup(nil)
	t.Cleanup(Close)

	if got := golog.GetConfig().URL; got != bounded.ZapSinkURL {
		t.Fatalf("go-log Config.URL = %q, want %q — go-log is not bounded", got, bounded.ZapSinkURL)
	}

	names := map[string]bool{}
	for _, s := range bounded.Stats() {
		names[s.Name] = true
	}
	if !names["golog"] {
		t.Errorf("go-log writer is not registered for metrics (registered: %v)", names)
	}
	if !names["stdlib"] {
		t.Errorf("stdlib writer is not registered for metrics (registered: %v)", names)
	}

	// A go-log line must be accepted without blocking (bounded sink).
	golog.Logger("logger-test").Warn("bounded go-log line")
}
