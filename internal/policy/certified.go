// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package policy

import (
	"fmt"
	"math"

	"hivenet_router/internal/auth"
)

// CertifiedLimits are the numbers a benchmark certified for one model on
// one replica. A serverless per-model document that carries them gets
// per-key limits derived from them (auth.DeriveKeyDefaults), so a key with no
// limits of its own is bounded on each model by that model's own envelope,
// not by one number sized for the largest model the key reaches. The
// admit_budget_tokens and max_input_tokens the derivation also needs are the
// policy's own fields.
type CertifiedLimits struct {
	// MaxModelLen is the engine's context window in tokens (prompt plus
	// output).
	MaxModelLen int `yaml:"max_model_len" json:"max_model_len"`
	// ITPMCeiling and OTPMCeiling are the input and output tokens per
	// minute one replica sustains.
	ITPMCeiling int `yaml:"itpm_ceiling" json:"itpm_ceiling"`
	OTPMCeiling int `yaml:"otpm_ceiling" json:"otpm_ceiling"`
	// SellableRPM is the request rate one replica serves without throttling
	// legitimate traffic (the highest over the certified traffic types). A
	// benchmark reports it as a fraction; it is rounded up before the
	// derivation.
	SellableRPM float64 `yaml:"sellable_rpm" json:"sellable_rpm"`
}

// maxSellableRPM bounds sellable_rpm so the rounded value always fits an
// int: no single replica comes near it.
const maxSellableRPM = 1e9

// KeyDefaults returns the per-key serverless limits derived from the
// policy's certified block, and false when the policy has none (or is not
// serverless). The derivation's rules are auth.DeriveKeyDefaults'.
func (p *Policy) KeyDefaults() (auth.KeyDefaults, bool) {
	if p == nil || p.Certified == nil || !p.IsServerless() {
		return auth.KeyDefaults{}, false
	}
	c := p.Certified
	return auth.DeriveKeyDefaults(auth.ModelLimits{
		AdmitBudgetTokens: p.AdmitBudgetTokens,
		MaxModelLen:       c.MaxModelLen,
		MaxInputTokens:    p.MaxInputTokens,
		ITPMCeiling:       c.ITPMCeiling,
		OTPMCeiling:       c.OTPMCeiling,
		SellableRPM:       int(math.Ceil(c.SellableRPM)),
	}), true
}

// KeyLimits returns the serverless per-key limits that apply to a key on
// this policy's model: each of the key's own values when it sets one,
// else the derived default scaled by the key's serverless_limit_factor
// (1 when unset). Without a certified block it is the key's own values,
// unchanged, and the per-key request rate is 0 (none).
//
// A scaled default never goes below what one full-size request needs, so
// a factor below 1 slows a key down without silently shortening the
// model's context for it: the input rate stays at least max_input_tokens,
// and the occupancy share at least one max_model_len request. The output
// and request rates stay at least 1 when their default is set.
func (p *Policy) KeyLimits(q auth.QuotaLimits) auth.KeyDefaults {
	out := auth.KeyDefaults{
		OccupancyShare:        q.MaxOccupancyShare,
		InputTokensPerMinute:  q.InputTokensPerMinute,
		OutputTokensPerMinute: q.OutputTokensPerMinute,
	}
	d, ok := p.KeyDefaults()
	if !ok {
		return out
	}
	f := q.ServerlessLimitFactor
	if f <= 0 {
		f = 1
	}
	if out.OccupancyShare <= 0 {
		share := d.OccupancyShare * f
		if floor := float64(p.Certified.MaxModelLen) / float64(p.AdmitBudgetTokens); share < floor {
			share = floor
		}
		out.OccupancyShare = min(share, 1)
	}
	if out.InputTokensPerMinute <= 0 {
		out.InputTokensPerMinute = max(scale(d.InputTokensPerMinute, f), p.MaxInputTokens)
	}
	if out.OutputTokensPerMinute <= 0 {
		// A small otpm_ceiling can truncate the derived rate to 0, which
		// would mean "no limit": a certified ceiling always derives at
		// least 1.
		out.OutputTokensPerMinute = scale(max(d.OutputTokensPerMinute, 1), f)
	}
	out.RequestsPerMinute = scale(d.RequestsPerMinute, f)
	return out
}

// scale multiplies a derived limit by a key's factor, keeping at least 1
// of a limit that is set: a scaled limit must slow a key down, never turn
// into "unlimited" (0) or a key that can do nothing.
func scale(v int, f float64) int {
	if v <= 0 {
		return 0
	}
	return max(int(float64(v)*f), 1)
}

// validateCertified checks a certified block. modelDoc is false for the
// global policy (--policy-file, _default.yaml, PUT /admin/policy), which
// governs every model with no document of its own: one model's certified
// numbers there would size every other model's keys.
func validateCertified(p *Policy, modelDoc bool) error {
	c := p.Certified
	if c == nil {
		return nil
	}
	if !modelDoc {
		return fmt.Errorf("policy: certified is only valid in per-model policy documents (it describes one model)")
	}
	if !p.IsServerless() {
		return fmt.Errorf("policy: certified requires mode: serverless (reserved replicas have no per-key limits)")
	}
	if c.MaxModelLen <= 0 || c.ITPMCeiling <= 0 || c.OTPMCeiling <= 0 {
		return fmt.Errorf("policy: certified.max_model_len, itpm_ceiling and otpm_ceiling must be > 0")
	}
	if math.IsNaN(c.SellableRPM) || c.SellableRPM <= 0 || c.SellableRPM > maxSellableRPM {
		return fmt.Errorf("policy: certified.sellable_rpm must be > 0 and at most %v, got %v", maxSellableRPM, c.SellableRPM)
	}
	if p.AdmitBudgetTokens <= 0 || p.MaxInputTokens <= 0 {
		return fmt.Errorf("policy: certified requires admit_budget_tokens and max_input_tokens > 0 (the per-key limits are derived from them too)")
	}
	if p.Profile != nil && p.Profile.ContextWindow > 0 && p.Profile.ContextWindow != c.MaxModelLen {
		return fmt.Errorf("policy: profile.context_window (%d) differs from certified.max_model_len (%d); they describe the same context window",
			p.Profile.ContextWindow, c.MaxModelLen)
	}
	// The same rule a key's own input_tokens_per_minute must meet: a bucket
	// below one maximum-size prompt silently caps the model's context.
	d, _ := p.KeyDefaults()
	if d.InputTokensPerMinute < p.MaxInputTokens {
		return fmt.Errorf("policy: the input tokens per minute derived from certified (%d, capped by itpm_ceiling) is below max_input_tokens (%d); one maximum-size prompt would not fit",
			d.InputTokensPerMinute, p.MaxInputTokens)
	}
	return nil
}
