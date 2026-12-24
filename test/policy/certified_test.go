// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Black-box tests for the certified block of a serverless per-model policy
// and the per-key limits derived from it: where the block is accepted, the
// numbers it must carry, and how a key's own values and its factor combine
// with the derived defaults.
package policy_test

import (
	"math"
	"strings"
	"testing"

	"hivenet_router/internal/auth"
	"hivenet_router/internal/policy"
)

// certifiedDoc is a serverless per-model document with a certified block:
// share = max(65536/400000, 0.40) = 0.40, ITPM = clamp(0.40×600000,
// 2×32768, 600000) = 240000, OTPM = 0.40×50000 = 20000, RPM = 2×ceil(12.3)
// = 26.
const certifiedDoc = `
models: [m]
mode: serverless
routing_policy:
  strategy: least-loaded
max_input_tokens: 32768
admit_budget_tokens: 400000
certified:
  max_model_len: 65536
  itpm_ceiling: 600000
  otpm_ceiling: 50000
  sellable_rpm: 12.3
`

func loadCertified(t *testing.T, doc string) *policy.Policy {
	t.Helper()
	p, err := policy.LoadModelDocBytes([]byte(doc))
	if err != nil {
		t.Fatalf("LoadModelDocBytes: %v", err)
	}
	return p
}

func TestCertified_DerivesKeyDefaults(t *testing.T) {
	p := loadCertified(t, certifiedDoc)
	d, ok := p.KeyDefaults()
	if !ok {
		t.Fatal("a serverless document with certified must derive key defaults")
	}
	want := auth.DeriveKeyDefaults(auth.ModelLimits{
		AdmitBudgetTokens: 400000, MaxModelLen: 65536, MaxInputTokens: 32768,
		ITPMCeiling: 600000, OTPMCeiling: 50000, SellableRPM: 13,
	})
	if d != want {
		t.Fatalf("defaults = %+v, want %+v", d, want)
	}
	if d.OccupancyShare != 0.40 || d.InputTokensPerMinute != 240000 || d.OutputTokensPerMinute != 20000 || d.RequestsPerMinute != 26 {
		t.Errorf("defaults = %+v, want share 0.40, ITPM 240000, OTPM 20000, RPM 26", d)
	}
}

func TestCertified_AbsentDerivesNothing(t *testing.T) {
	p := loadCertified(t, certifiedDoc[:strings.Index(certifiedDoc, "certified:")])
	if _, ok := p.KeyDefaults(); ok {
		t.Error("no certified block: no defaults")
	}
}

// Each document is refused, with an error naming why.
func TestCertified_Refused(t *testing.T) {
	cases := []struct {
		name, doc, want string
	}{
		{"reserved policy", strings.Replace(certifiedDoc, "mode: serverless", "mode: reserved", 1), "serverless"},
		{"mode omitted", strings.Replace(certifiedDoc, "mode: serverless\n", "", 1), "serverless"},
		{"no admit budget", strings.Replace(certifiedDoc, "admit_budget_tokens: 400000\n", "", 1), "admit_budget_tokens"},
		{"no max input", strings.Replace(certifiedDoc, "max_input_tokens: 32768\n", "", 1), "max_input_tokens"},
		{"zero max_model_len", strings.Replace(certifiedDoc, "max_model_len: 65536", "max_model_len: 0", 1), "max_model_len"},
		{"negative otpm", strings.Replace(certifiedDoc, "otpm_ceiling: 50000", "otpm_ceiling: -1", 1), "otpm_ceiling"},
		{"zero sellable rpm", strings.Replace(certifiedDoc, "sellable_rpm: 12.3", "sellable_rpm: 0", 1), "sellable_rpm"},
		{"nan sellable rpm", strings.Replace(certifiedDoc, "sellable_rpm: 12.3", "sellable_rpm: .nan", 1), "sellable_rpm"},
		{"inf sellable rpm", strings.Replace(certifiedDoc, "sellable_rpm: 12.3", "sellable_rpm: .inf", 1), "sellable_rpm"},
		// A ceiling below one full prompt: the derived ITPM (capped by the
		// ceiling) could never admit a max_input_tokens request.
		{"itpm below max input", strings.Replace(certifiedDoc, "itpm_ceiling: 600000", "itpm_ceiling: 30000", 1), "max_input_tokens"},
		{"context window mismatch", certifiedDoc + "profile:\n  context_window: 131072\n", "context_window"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := policy.LoadModelDocBytes([]byte(c.doc))
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %q does not mention %q", err, c.want)
			}
		})
	}
}

// A profile whose context window matches the certified one is fine.
func TestCertified_MatchingContextWindowAccepted(t *testing.T) {
	loadCertified(t, certifiedDoc+"profile:\n  context_window: 65536\n")
}

// The global policy governs every model without a document of its own:
// one model's certified numbers there would size every other model's keys.
func TestCertified_RefusedOnGlobalPolicy(t *testing.T) {
	_, err := policy.LoadBytes([]byte(certifiedDoc))
	if err == nil || !strings.Contains(err.Error(), "per-model") {
		t.Fatalf("global policy with certified: err = %v, want a per-model-only error", err)
	}
}

// A profile- or alias-only document inherits the global routing and
// admission: it cannot carry admission numbers.
func TestCertified_RefusedOnProfileOnlyDocument(t *testing.T) {
	doc := `
models: [m]
profile:
  context_window: 65536
certified:
  max_model_len: 65536
  itpm_ceiling: 600000
  otpm_ceiling: 50000
  sellable_rpm: 12
`
	if _, err := policy.LoadModelDocBytes([]byte(doc)); err == nil {
		t.Fatal("a profile-only document with certified was accepted")
	}
}

// --- KeyLimits: the limits that apply to one key ----------------------------

func TestKeyLimits_DefaultsForAKeyWithNoValues(t *testing.T) {
	p := loadCertified(t, certifiedDoc)
	got := p.KeyLimits(auth.QuotaLimits{})
	want := auth.KeyDefaults{OccupancyShare: 0.40, InputTokensPerMinute: 240000, OutputTokensPerMinute: 20000, RequestsPerMinute: 26}
	if got != want {
		t.Errorf("limits = %+v, want %+v", got, want)
	}
}

func TestKeyLimits_KeyValueWins(t *testing.T) {
	p := loadCertified(t, certifiedDoc)
	got := p.KeyLimits(auth.QuotaLimits{
		MaxOccupancyShare: 0.9, InputTokensPerMinute: 500000, OutputTokensPerMinute: 7,
		ServerlessLimitFactor: 3, // applies to the defaults only
	})
	if got.OccupancyShare != 0.9 || got.InputTokensPerMinute != 500000 || got.OutputTokensPerMinute != 7 {
		t.Errorf("the key's own values must win, got %+v", got)
	}
	if got.RequestsPerMinute != 78 { // the request rate has no key value: 26 × 3
		t.Errorf("RPM = %d, want 78 (default × factor)", got.RequestsPerMinute)
	}
}

func TestKeyLimits_FactorScalesDefaults(t *testing.T) {
	p := loadCertified(t, certifiedDoc)
	got := p.KeyLimits(auth.QuotaLimits{ServerlessLimitFactor: 2})
	want := auth.KeyDefaults{OccupancyShare: 0.80, InputTokensPerMinute: 480000, OutputTokensPerMinute: 40000, RequestsPerMinute: 52}
	if math.Abs(got.OccupancyShare-want.OccupancyShare) > 1e-9 || got.InputTokensPerMinute != want.InputTokensPerMinute ||
		got.OutputTokensPerMinute != want.OutputTokensPerMinute || got.RequestsPerMinute != want.RequestsPerMinute {
		t.Errorf("limits = %+v, want %+v", got, want)
	}
	// The share never exceeds the whole pool.
	if got := p.KeyLimits(auth.QuotaLimits{ServerlessLimitFactor: 10}); got.OccupancyShare != 1 {
		t.Errorf("share with factor 10 = %v, want 1 (capped)", got.OccupancyShare)
	}
}

// A factor below 1 slows a key down but never shortens the model's context
// for it: ITPM stays at least max_input_tokens, the share at least one
// max_model_len request, OTPM and RPM at least 1.
func TestKeyLimits_SmallFactorFloors(t *testing.T) {
	p := loadCertified(t, certifiedDoc)
	got := p.KeyLimits(auth.QuotaLimits{ServerlessLimitFactor: 0.00001})
	if got.InputTokensPerMinute != 32768 {
		t.Errorf("ITPM = %d, want max_input_tokens 32768", got.InputTokensPerMinute)
	}
	if floor := 65536.0 / 400000.0; math.Abs(got.OccupancyShare-floor) > 1e-9 {
		t.Errorf("share = %v, want max_model_len/admit_budget_tokens %v", got.OccupancyShare, floor)
	}
	if got.OutputTokensPerMinute != 1 || got.RequestsPerMinute != 1 {
		t.Errorf("OTPM = %d, RPM = %d, want 1 and 1", got.OutputTokensPerMinute, got.RequestsPerMinute)
	}
}

// Without a certified block, the limits are the key's own values exactly,
// with no per-model request rate: the behaviour before certified existed.
func TestKeyLimits_NoCertifiedKeepsKeyValues(t *testing.T) {
	p := &policy.Policy{Mode: policy.ModeServerless, AdmitBudgetTokens: 1000, MaxInputTokens: 10}
	q := auth.QuotaLimits{MaxOccupancyShare: 0.3, InputTokensPerMinute: 100, ServerlessLimitFactor: 5}
	got := p.KeyLimits(q)
	if got != (auth.KeyDefaults{OccupancyShare: 0.3, InputTokensPerMinute: 100}) {
		t.Errorf("limits = %+v, want the key's own values only", got)
	}
}

// TestKeyLimits_SmallOTPMCeilingStillLimits: a certified otpm_ceiling of 1
// or 2 truncates share × ceiling to 0, which as a limit means "none"; the
// derived output rate stays at least 1, with or without a factor.
func TestKeyLimits_SmallOTPMCeilingStillLimits(t *testing.T) {
	for _, ceiling := range []string{"1", "2"} {
		doc := strings.Replace(certifiedDoc, "otpm_ceiling: 50000", "otpm_ceiling: "+ceiling, 1)
		p := loadCertified(t, doc)
		for _, f := range []float64{0, 0.5, 1} {
			l := p.KeyLimits(auth.QuotaLimits{ServerlessLimitFactor: f})
			if l.OutputTokensPerMinute < 1 {
				t.Errorf("otpm_ceiling %s, factor %v: output rate = %d, want at least 1 (0 is no limit)", ceiling, f, l.OutputTokensPerMinute)
			}
		}
	}
}
