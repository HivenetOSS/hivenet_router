// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package contenttest checks, in tests, that values carrying customer
// content print none of it: the content-free logging guarantee of
// domain.Content, domain.Text and the carrier structs of each package.
package contenttest

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Verbs are the fmt verbs a log line could use. %p is not among them: fmt
// applies it before any Format method (a guard rejects it in log calls).
var Verbs = []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%T %v", "%10.3s", "%-v"}

// Prints is everything printf-style logging, an error wrap or a span
// status would show of v: every verb, of v and of a pointer to it when
// addressable, inside a slice and a map, wrapped in an error, and through
// the router's logger (zap, printf-style).
func Prints(v any) []string {
	var outs []string
	vals := []any{v, []any{v}, map[string]any{"k": v}, struct{ V any }{v}}
	for _, x := range vals {
		for _, verb := range Verbs {
			outs = append(outs, fmt.Sprintf(verb, x))
		}
		outs = append(outs, fmt.Sprint(x), fmt.Sprintln(x), fmt.Errorf("wrap: %v", x).Error())
	}
	var zb bytes.Buffer
	zl := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&zb), zapcore.DebugLevel))
	zl.Sugar().Infof("v=%v %+v %s", v, v, v)
	_ = zl.Sync()
	return append(outs, zb.String())
}

// NeverPrinted fails t for every value whose Prints show marker.
func NeverPrinted(t testing.TB, marker string, values map[string]any) {
	t.Helper()
	for name, v := range values {
		for _, out := range Prints(v) {
			if strings.Contains(out, marker) {
				t.Errorf("%s printed its content: %s", name, out)
				break
			}
		}
	}
}
