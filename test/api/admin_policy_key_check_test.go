// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Black-box tests for the admin API's policy pushes and the serverless
// per-key fields of a key push: a policy pushed with PUT /admin/policy or
// PUT /admin/policy/models/{name} must pass the same key cross-check a
// policy reload runs before it replaces the active one, and a key's
// serverless_limit_factor is bounded like every key source bounds it.
package api_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/api"
	"hivenet_router/internal/policy"

	"github.com/gin-gonic/gin"
)

const pushedPolicy = `
models: [m]
mode: serverless
max_input_tokens: 4096
routing_policy:
  strategy: least-loaded
`

// newPolicyPushHandlers returns Handlers whose executor the test can read.
func newPolicyPushHandlers() (*api.Handlers, *policy.Executor) {
	exec := policy.NewExecutor(nil, nil, &policy.Policy{RoutingPolicy: policy.PolicyStep{Strategy: "least-loaded"}}, 0, 0)
	h := api.NewHandlers(
		nil, nil, nil, time.Second,
		exec, nil, nil,
		nil, nil, nil, nil, nil, nil, nil, nil,
		nil, nil, nil, nil,
		nil, nil,
	)
	return h, exec
}

func putPolicy(h *api.Handlers, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
	if name, ok := strings.CutPrefix(path, "/admin/policy/models"); ok {
		c.Params = gin.Params{{Key: "name", Value: name}}
		h.PutModelPolicy(c)
	} else {
		h.PutPolicy(c)
	}
	return w
}

// The check refuses: both pushes answer 400 with its error, and the active
// policies are unchanged.
func TestAdminPolicyPush_RefusedByKeyCheck(t *testing.T) {
	h, exec := newPolicyPushHandlers()
	var checked []*policy.Policy
	h.SetPolicyKeyCheck(func(ps []*policy.Policy) error {
		checked = ps
		return errors.New("key entry 0 on serverless models [m]: input_tokens_per_minute (100) is below the policy max_input_tokens (4096)")
	})

	w := putPolicy(h, "/admin/policy", pushedPolicy)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "input_tokens_per_minute") {
		t.Fatalf("PUT /admin/policy: %d %s, want 400 with the key check's error", w.Code, w.Body.String())
	}
	if len(checked) != 1 || checked[0].MaxInputTokens != 4096 {
		t.Errorf("the check must see the pushed policy, got %v", checked)
	}

	w = putPolicy(h, "/admin/policy/models/m-doc", pushedPolicy)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("PUT /admin/policy/models: %d %s, want 400", w.Code, w.Body.String())
	}
	if len(exec.GetNamedPolicies()) != 0 {
		t.Error("a refused per-model document must not be installed")
	}
	if exec.GetPolicy().MaxInputTokens != 0 {
		t.Error("a refused global policy must not replace the active one")
	}
}

// The check passes: both pushes are applied.
func TestAdminPolicyPush_AcceptedByKeyCheck(t *testing.T) {
	h, _ := newPolicyPushHandlers()
	h.SetPolicyKeyCheck(func([]*policy.Policy) error { return nil })
	if w := putPolicy(h, "/admin/policy", pushedPolicy); w.Code != http.StatusOK {
		t.Fatalf("PUT /admin/policy: %d %s", w.Code, w.Body.String())
	}
	if w := putPolicy(h, "/admin/policy/models/m-doc", pushedPolicy); w.Code != http.StatusOK {
		t.Fatalf("PUT /admin/policy/models: %d %s", w.Code, w.Body.String())
	}
}

// A per-model document with a certified block is accepted through the
// admin API; the global policy refuses it.
func TestAdminPolicyPush_Certified(t *testing.T) {
	h, _ := newPolicyPushHandlers()
	doc := pushedPolicy + "admit_budget_tokens: 100000\ncertified:\n  max_model_len: 8192\n  itpm_ceiling: 200000\n  otpm_ceiling: 20000\n  sellable_rpm: 6.5\n"
	if w := putPolicy(h, "/admin/policy/models/m-doc", doc); w.Code != http.StatusOK {
		t.Fatalf("per-model document with certified: %d %s", w.Code, w.Body.String())
	}
	if w := putPolicy(h, "/admin/policy", doc); w.Code != http.StatusBadRequest {
		t.Fatalf("global policy with certified: %d, want 400", w.Code)
	}
}

func upsertFactor(t *testing.T, h *api.Handlers, factor float64) *httptest.ResponseRecorder {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"version": "v1", "key_hash": strings.Repeat("ab", 32), "owner": "acme", "name": "k",
		"enabled": true, "serverless_limit_factor": factor,
	})
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPut, "/admin/api-keys/k1", bytes.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "id", Value: "k1"}}
	h.UpsertAPIKey(c)
	return w
}

func TestAdminUpsert_LimitFactor(t *testing.T) {
	h, reg := newAdminKeyHandlers(&policy.Policy{})
	for _, bad := range []float64{-1, 101} {
		if w := upsertFactor(t, h, bad); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "serverless_limit_factor") {
			t.Errorf("factor %v: %d %s, want 400 naming serverless_limit_factor", bad, w.Code, w.Body.String())
		}
	}
	if w := upsertFactor(t, h, 2.5); w.Code != http.StatusOK {
		t.Fatalf("factor 2.5: %d %s", w.Code, w.Body.String())
	}
	if k, _ := reg.GetKey("k1"); k.Quota.ServerlessLimitFactor != 2.5 {
		t.Errorf("stored factor = %v, want 2.5", k.Quota.ServerlessLimitFactor)
	}
}
