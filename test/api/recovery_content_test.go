// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gin-gonic/gin/binding"

	"hivenet_router/internal/api"
	"hivenet_router/internal/domain"
)

// TestRecovery_PanicPrintsNoContent: a handler that panics after reading a
// request is recovered with a 500, and what the recovery prints (the panic,
// the stack, the request's headers) holds neither the body nor the API key.
func TestRecovery_PanicPrintsNoContent(t *testing.T) {
	const marker = "canary-recovery-a41e"
	const key = "sk-canary-recovery-key-77"
	var out bytes.Buffer
	prev := gin.DefaultErrorWriter
	gin.DefaultErrorWriter = &out
	t.Cleanup(func() { gin.DefaultErrorWriter = prev })

	r := gin.New()
	r.Use(api.RecoveryMiddleware())
	r.POST("/v1/chat/completions", func(c *gin.Context) {
		var req domain.ChatRequest
		_ = c.ShouldBindBodyWith(&req, binding.JSON)
		panic(errors.New("handler bug after decoding " + req.Model))
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"`+marker+`"}]}`))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("HTTP %d, want 500", w.Code)
	}
	if !strings.Contains(out.String(), "handler bug after decoding m") {
		t.Fatalf("the recovery printed no panic; the check would prove nothing: %q", out.String())
	}
	for what, s := range map[string]string{"body": marker, "API key": key} {
		if strings.Contains(out.String(), s) {
			t.Errorf("the recovery output holds the %s:\n%s", what, out.String())
		}
	}
}
