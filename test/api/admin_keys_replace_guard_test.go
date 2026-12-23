// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package api_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hivenet_router/internal/api"
	"hivenet_router/internal/policy"

	"github.com/gin-gonic/gin"
)

// A replace whose "keys" is absent, null or misspelled is refused and changes
// nothing; "keys": [] still removes the owner's keys on purpose. An owner
// name over 256 bytes is refused before anything is written.
func TestAdminKeys_ReplaceNeedsKeysAndBoundedOwner(t *testing.T) {
	h, reg := newAdminKeyHandlers(&policy.Policy{})
	reg.SetPerOwnerVersions(true)
	sum := sha256.Sum256([]byte("tok-a1"))
	a1 := `{"id":"a1","key_hash":"` + hex.EncodeToString(sum[:]) + `","owner":"org-a","name":"n","enabled":true,"allowed_models":["m"]}`
	post := func(target, body string) int {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodPost, target, bytes.NewReader([]byte(body)))
		c.Request.Header.Set("Content-Type", "application/json")
		(*api.Handlers).ReplaceAPIKeys(h, c)
		return w.Code
	}
	present := func() bool {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		req.Header.Set("Authorization", "Bearer tok-a1")
		_, err := reg.Authenticate(req)
		return err == nil
	}

	if code := post("/admin/api-keys/replace?owner=org-a", `{"version":"rev_00000001","keys":[`+a1+`]}`); code != http.StatusOK || !present() {
		t.Fatalf("setup: %d present=%v", code, present())
	}
	for _, body := range []string{
		`{"version":"rev_00000002"}`,
		`{"version":"rev_00000002","keys":null}`,
		`{"version":"rev_00000002","key":[]}`,
	} {
		if code := post("/admin/api-keys/replace?owner=org-a", body); code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", body, code)
		}
		if !present() {
			t.Fatalf("%s removed the owner's keys", body)
		}
	}
	if code := post("/admin/api-keys/replace?owner=org-a", `{"version":"rev_00000003","keys":[]}`); code != http.StatusOK || present() {
		t.Fatalf(`"keys": [] : status %d present=%v, want 200 and the key gone`, code, present())
	}

	long := strings.Repeat("o", 300)
	if code := post("/admin/api-keys/replace?owner="+long, `{"version":"rev_00000001","keys":[]}`); code != http.StatusBadRequest {
		t.Errorf("300-byte owner: status %d, want 400", code)
	}
}
