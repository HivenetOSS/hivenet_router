// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hivenet_router/internal/admission"
	"hivenet_router/internal/redirect"

	"github.com/gin-gonic/gin"
)

// TestMayOverloadSpill_Guards checks the requests the overload spill must
// never redirect: a request held while its model woke, a dedicated request,
// count_tokens, embeddings and rerank. A plain shared chat request may spill.
func TestMayOverloadSpill_Guards(t *testing.T) {
	h := &Handlers{redirect: &redirect.Redirector{Spill: true}, admission: admission.NewController(1, 0)}
	ctx := func(path string, set func(*gin.Context)) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, path, nil)
		if set != nil {
			set(c)
		}
		return c
	}
	for _, tc := range []struct {
		name string
		c    *gin.Context
		want bool
	}{
		{"shared chat request", ctx("/v1/chat/completions", nil), true},
		{"shared messages request", ctx("/v1/messages", nil), true},
		{"held while its model woke", ctx("/v1/chat/completions", func(c *gin.Context) {
			c.Set(ctxKeyHoldDeadline, time.Now().Add(time.Minute))
		}), false},
		{"dedicated replicas", ctx("/v1/chat/completions", func(c *gin.Context) {
			c.Set(ctxKeyReservation, "acme")
		}), false},
		{"count_tokens", ctx(countTokensPath, nil), false},
		{"embeddings", ctx("/v1/embeddings", nil), false},
		{"rerank", ctx("/v1/rerank", nil), false},
		{"spill already found no target", ctx("/v1/chat/completions", func(c *gin.Context) {
			c.Set(ctxKeySpillTried, true)
		}), false},
	} {
		if got := h.mayOverloadSpill(tc.c); got != tc.want {
			t.Errorf("%s: mayOverloadSpill = %v, want %v", tc.name, got, tc.want)
		}
	}
}
