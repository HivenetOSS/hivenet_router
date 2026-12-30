// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package tokenizer estimates prompt token counts for admission control. It
// replaces the fixed len/4 heuristic with a per-model learned ratio: the router
// admits on an estimate, then folds the exact prompt_tokens the backend reports
// back into the ratio via an EWMA, so future estimates self-calibrate to each
// model's real tokenizer without embedding one. This is the industry pattern
// ("estimate on admission, true up on actuals") and needs no per-request tokenize
// hop on the hot path.
package tokenizer

import (
	"math"
	"sync"
)

const (
	// coldStartCharsPerToken is the assumed density before any sample. Code
	// tokenizes denser than prose (~3.2 chars/token), so starting at 3.2 rather
	// than 4 keeps the cold estimate from under-counting coding inputs by ~20%.
	coldStartCharsPerToken = 3.2

	// defaultAlpha is the EWMA weight of each new sample. 0.2 converges within a
	// couple dozen requests while staying stable against per-request noise.
	defaultAlpha = 0.2

	// perMessageOverhead floors the estimate so a textless (image/tool-only)
	// request is still counted rather than measured as zero.
	perMessageOverhead = 4

	// minRatio / maxRatio bound each observed sample before it is folded into
	// the EWMA. Real tokenizers sit between ~20 bytes/token (padding-heavy
	// prompts) and ~1 byte/token (dense CJK / emoji text); a sample outside
	// that band means the reported prompt_tokens covered content the byte
	// count cannot see (a dialect quirk, unmodeled request fields) and would
	// poison the model's ratio — clamping keeps one bad sample from swinging
	// every subsequent estimate.
	minRatio = 1.0 / 20.0
	maxRatio = 1.0
)

// MinLearnBytes is the smallest prompt (in text bytes) whose usage is folded
// into the ratio. Chat templates add a fixed per-request header the byte count
// cannot see (~70-90 tokens on gpt-oss's harmony format), so a short prompt's
// prompt_tokens/bytes is dominated by that overhead: a 2-byte "hi" reports ~80
// tokens and would teach a ratio clamped to 1.0, ~6x the real prose density.
// A few such samples pushed long-prompt estimates 25-200% over the backend's
// count and made B1 reject prompts the model accepts. At 4 KB the header is a
// few percent of the count, so only prompts where the byte ratio is meaningful
// teach the estimator; short prompts are still estimated, just not learned from.
const MinLearnBytes = 4096

// ColdStartTokensPerByte is the tokens-per-byte ratio the estimator assumes
// for a model with no sample yet.
const ColdStartTokensPerByte = 1.0 / coldStartCharsPerToken

// legacyTokensPerByte is the old fixed len/4 density. A completion is never
// estimated below it: a ratio learned from prose prompts must not bill dense
// output (digits, code) for less than the legacy estimate did.
const legacyTokensPerByte = 0.25

// TokensForBytes returns the tokens n bytes of text count for at ratio
// tokens per byte, rounded up like Estimate. 0 for n <= 0.
func TokensForBytes(n int, ratio float64) int {
	if n <= 0 {
		return 0
	}
	return int(math.Ceil(float64(n) * ratio))
}

// CompletionRatio returns the tokens-per-byte ratio streamed output is
// estimated at, from a model's admission ratio r: the cold-start ratio when r
// is unknown (<= 0), and never below the legacy 1/4.
func CompletionRatio(r float64) float64 {
	if r <= 0 {
		return ColdStartTokensPerByte
	}
	return max(r, legacyTokensPerByte)
}

// Estimator holds a per-model tokens-per-byte ratio, learned from backend usage.
// It is safe for concurrent use.
type Estimator struct {
	alpha float64
	cold  float64 // cold-start tokens per byte

	mu    sync.RWMutex
	ratio map[string]float64 // model → learned tokens-per-byte
}

// NewEstimator returns an Estimator seeded with the code-leaning cold-start
// density; each model's ratio then converges to its own measured value.
func NewEstimator() *Estimator {
	return &Estimator{
		alpha: defaultAlpha,
		cold:  ColdStartTokensPerByte,
		ratio: make(map[string]float64),
	}
}

// ratioFor returns the model's learned ratio, or the cold-start ratio if it has
// no sample yet.
func (e *Estimator) ratioFor(model string) float64 {
	e.mu.RLock()
	r, ok := e.ratio[model]
	e.mu.RUnlock()
	if ok {
		return r
	}
	return e.cold
}

// Estimate returns the estimated prompt tokens for textBytes of message content
// (plus any system prompt) across messageCount messages, using the model's
// learned tokens-per-byte ratio. The result is floored at a per-message overhead
// so a request with no estimable text is still counted.
func (e *Estimator) Estimate(model string, textBytes, messageCount int) int {
	// Round up: for admission control, under-estimating is the unsafe direction,
	// so bias the fractional token toward more headroom, not less.
	est := int(math.Ceil(float64(textBytes) * e.ratioFor(model)))
	if floor := messageCount * perMessageOverhead; est < floor {
		est = floor
	}
	return est
}

// Observe folds an exact prompt_tokens (from a backend usage report) for a
// request of textBytes into the model's ratio via EWMA. The first sample blends
// with the cold-start ratio, so the estimate moves off cold-start gradually
// rather than snapping to one noisy request. Non-positive samples and prompts
// under MinLearnBytes are ignored.
func (e *Estimator) Observe(model string, textBytes, promptTokens int) {
	if textBytes < MinLearnBytes || promptTokens <= 0 {
		return
	}
	obs := float64(promptTokens) / float64(textBytes)
	if obs < minRatio {
		obs = minRatio
	}
	if obs > maxRatio {
		obs = maxRatio
	}
	e.mu.Lock()
	cur, ok := e.ratio[model]
	if !ok {
		cur = e.cold
	}
	e.ratio[model] = e.alpha*obs + (1-e.alpha)*cur
	e.mu.Unlock()
}

// RatioFor exposes the current tokens-per-byte ratio for a model, for tests and
// diagnostics.
func (e *Estimator) RatioFor(model string) float64 { return e.ratioFor(model) }

// Learned returns the model's learned tokens-per-byte ratio, and false when it
// has no sample yet (the cold-start ratio is not returned).
func (e *Estimator) Learned(model string) (ratio float64, ok bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ratio, ok = e.ratio[model]
	return ratio, ok
}
