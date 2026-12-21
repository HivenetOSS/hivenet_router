// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"bytes"
	"encoding/json"
)

// Wire contract between the router and the billing service (HTTP/JSON over
// HTTPS; docs/security/billing.mdx is the reference):
//
//	GET  {url}/users/{user_id}   lookup: the user's Snapshot (404: unknown
//	                              account). Subscribes the router named by the
//	                              X-Router header.
//	POST {url}/subs               SubsRequest -> SubsResponse: add (resync
//	                              after a reconnect, answered with the current
//	                              states) or remove (cache eviction).
//	GET  {url}/push?router={id}   server-sent events: one "data: <Snapshot>"
//	                              line per change; any line (": hb") every
//	                              few seconds is a heartbeat.
//	POST {url}/usage              UsageBatch; 200 means every record is stored.
//
// Every call carries "Authorization: Bearer <token>" when a token is
// configured, and X-Router. Every push carries the user's whole state, so the
// router replaces its entry when Version is not older than the one it holds.
// The service URLs are replicas of one service (active/standby), not shards:
// any of them answers for every user.

// Snapshot is the per-user authorization state the billing service hands a
// router, on a lookup and on every push.
type Snapshot struct {
	UserID     ID     `json:"user_id"`
	Event      string `json:"event,omitempty"` // block | unblock | amount; empty on lookups
	Authorized bool   `json:"authorized"`
	Reason     string `json:"reason,omitempty"` // why not authorized, e.g. no_credits
	// Cut: stop the user's running requests too, not only new ones. The
	// service decides (it sets it with no_credits, and for a stolen key or
	// abuse); the router keeps no list of reasons. Meaningful only when
	// Authorized is false.
	Cut bool `json:"cut,omitempty"`
	// Amount is the user's projected balance, in the unit Prices are in.
	Amount float64 `json:"amount"`
	// Subscribers is how many routers hold the user: in an outage each spends
	// at most Amount / Subscribers.
	Subscribers int `json:"subscribers"`
	// Low: the balance is low, so the router stops the user at Amount itself
	// without waiting for the block push.
	Low bool `json:"low,omitempty"`
	// Version is monotonic per user and must survive service restarts.
	Version int64 `json:"version"`
	// Prices is required: the cost of one token per model ("*" for models
	// not listed), in the unit of Amount. The router keeps the last table
	// from a state that was not stale. Without one it cannot count spend, so
	// it falls back to counting tokens (Config.UnpricedTokenCost).
	Prices map[string]Price `json:"prices,omitempty"`
	// PricesVersion is the table's own version, monotonic: the table is
	// global but Version is per user, so a state that is fresh for one user
	// must not replace a newer table another user brought. An empty table is
	// treated as missing.
	PricesVersion int64 `json:"prices_version,omitempty"`
}

// Price is the cost of one token, in the unit of Snapshot.Amount.
type Price struct {
	Input  float64 `json:"input"`
	Output float64 `json:"output"`
}

// SubsRequest maintains the router's subscriptions.
type SubsRequest struct {
	Router string   `json:"router"`
	Add    []string `json:"add,omitempty"`
	Remove []string `json:"remove,omitempty"`
}

// SubsResponse answers SubsRequest.Add with the current states.
type SubsResponse struct {
	States []Snapshot `json:"states"`
}

// Outcome of a finished request. Billed: ok, aborted and error (the tokens
// served before it ended). Not billed: interrupted.
const (
	OutcomeOK = "ok"
	// OutcomeAborted: the request was stopped while tokens were being
	// served on purpose: billing stopped it (no_credits, outage_cap, a
	// service cut) or the client went away. Billed.
	OutcomeAborted = "aborted"
	// OutcomeError: the request failed with an error after reaching a
	// backend. Billed for what the backend reports.
	OutcomeError = "error"
	// OutcomeInterrupted: our side broke the request (router shutdown or
	// crash, a backend stream truncated). Never billed.
	OutcomeInterrupted = "interrupted"
)

// Reasons on a final record. See docs/security/billing.mdx for which are
// billed: every reason of an aborted request is, no reason of an
// interrupted one is.
const (
	ReasonNoCredits      = "no_credits"       // aborted: the balance ran out
	ReasonOutageCap      = "outage_cap"       // aborted: this router's outage share is spent
	ReasonServiceCut     = "cut"              // aborted: the service set Cut with another reason
	ReasonClientGone     = "client_gone"      // aborted: the client disconnected
	ReasonTimeout        = "timeout"          // aborted: the request deadline cut the stream; the tokens served are billed
	ReasonShutdown       = "shutdown"         // interrupted: the router stopped
	ReasonRouterRestart  = "router_restart"   // interrupted: the router died; closed on its next start
	ReasonUpstreamError  = "upstream_error"   // interrupted: the backend stream failed mid-generation
	ReasonMissingTerm    = "missing_terminal" // interrupted: the backend stream ended without its terminal event
	ReasonUnknownAccount = "unknown_account"  // refusal: the service does not know the account
)

// Request kinds on a usage record.
const (
	KindChat      = "chat"
	KindEmbedding = "embedding"
	KindRerank    = "rerank"
)

// UsageRecord is one metered usage unit. Final=false carries a running
// stream's latest counts (the latest wins); Final=true is the request's
// usage, written once (dedup on RequestID). Heartbeat=true carries no usage:
// it says router instance Instance is alive, so the service can close the
// streams of an instance that went silent.
type UsageRecord struct {
	RequestID    string `json:"request_id,omitempty"`
	UserID       string `json:"user_id,omitempty"`
	KeyID        string `json:"key_id,omitempty"`
	Model        string `json:"model,omitempty"`
	Kind         string `json:"kind,omitempty"` // chat | embedding | rerank
	InputTokens  int    `json:"input_tokens"`
	OutputTokens int    `json:"output_tokens"`
	// CachedInputTokens is the part of InputTokens the backend reported
	// serving from its prompt cache (final only; 0 when it did not report
	// one). Compute may price it differently.
	CachedInputTokens int `json:"cached_input_tokens,omitempty"`
	// Exact: the counts came from the backend's usage object, not an estimate.
	Exact   bool   `json:"exact"`
	Final   bool   `json:"final"`
	Outcome string `json:"outcome,omitempty"` // final only
	// Reason says why a request was aborted or interrupted (final only).
	Reason   string `json:"reason,omitempty"`
	Site     string `json:"site,omitempty"`
	RouterID string `json:"router_id"`
	// Instance identifies this router process: a restart is a new instance.
	Instance  string `json:"instance"`
	Heartbeat bool   `json:"heartbeat,omitempty"`
	StartedAt int64  `json:"started_at,omitempty"` // unix ms
	Ts        int64  `json:"ts"`                   // unix ms; the end for a final
}

// UsageBatch is the body of POST /usage.
type UsageBatch struct {
	Records []UsageRecord `json:"records"`
}

// ID is an account id. The router sends it as a string; it reads it as a
// string or as a JSON number, for services that key accounts by integer.
type ID string

// UnmarshalJSON accepts "abc" and 123.
func (id *ID) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] != '"' && !bytes.Equal(b, []byte("null")) {
		var n json.Number
		if err := json.Unmarshal(b, &n); err != nil {
			return err
		}
		*id = ID(n.String())
		return nil
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	*id = ID(s)
	return nil
}
