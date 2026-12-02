// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package billing

import (
	"bytes"
	"encoding/json"
)

// Wire contract between the router and the billing service (HTTP/JSON):
//
//	GET  {url}/users/{user_id}   lookup: the user's Snapshot. Subscribes the
//	                              router named by the X-Router header.
//	POST {url}/subs               SubsRequest -> SubsResponse: add (resync
//	                              after a reconnect, answered with the current
//	                              states) or remove (cache eviction).
//	GET  {url}/push?router={id}   server-sent events: one "data: <Snapshot>"
//	                              line per change; any line (": hb") every
//	                              few seconds is a heartbeat.
//	POST {url}/usage              UsageBatch; 200 means every record is stored.
//
// Every push carries the user's whole state, so the router replaces its entry
// when Version is not older than the one it holds.

// Snapshot is the per-user authorization state the billing service hands a
// router, on a lookup and on every push.
type Snapshot struct {
	UserID     ID     `json:"user_id"`
	Event      string `json:"event,omitempty"` // block | unblock | amount; empty on lookups
	Authorized bool   `json:"authorized"`
	Reason     string `json:"reason,omitempty"` // why not authorized, e.g. no_credits
	// Amount is the user's projected balance, in the unit Prices are in.
	Amount float64 `json:"amount"`
	// Subscribers is how many routers hold the user: in an outage each spends
	// at most Amount / Subscribers.
	Subscribers int `json:"subscribers"`
	// Low: the balance is low, so the router stops the user at Amount itself
	// without waiting for the block push.
	Low     bool  `json:"low,omitempty"`
	Version int64 `json:"version"` // monotonic per user
	// Prices, when present, replace the router's price table (per model;
	// "*" is the default for models not listed).
	Prices map[string]Price `json:"prices,omitempty"`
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

// Outcome of a finished request.
const (
	OutcomeOK      = "ok"
	OutcomeAborted = "aborted" // cut by the router (billing stop) or the client went away
	OutcomeError   = "error"
)

// UsageRecord is one metered usage unit. Final=false carries a running
// stream's latest counts (the latest wins); Final=true is the request's
// usage, written once (dedup on RequestID).
type UsageRecord struct {
	RequestID    string `json:"request_id"`
	UserID       string `json:"user_id"`
	KeyID        string `json:"key_id,omitempty"`
	Model        string `json:"model"`
	InputTokens  int    `json:"input_tokens"`
	OutputTokens int    `json:"output_tokens"`
	// Exact: the counts came from the backend's usage object, not an estimate.
	Exact   bool   `json:"exact"`
	Final   bool   `json:"final"`
	Outcome string `json:"outcome,omitempty"` // final only
	// Reason says why a stream was cut (final, outcome aborted).
	Reason    string `json:"reason,omitempty"`
	Policloud string `json:"policloud,omitempty"`
	RouterID  string `json:"router_id"`
	StartedAt int64  `json:"started_at"` // unix ms
	Ts        int64  `json:"ts"`         // unix ms; the end for a final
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
