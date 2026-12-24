// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net/http"
	"sync"
	"time"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/prefixhash"
)

// Prefix-aware routing, agent side. The router sends a request's anchors
// (keyed hashes of its message prefixes) in domain.HeaderPrefixAnchors. When
// the engine can return the prompt's tokens (vLLM: return_token_ids), the
// agent asks for them, strips them from the response, hashes the prompt into
// keyed blocks and tells every router which blocks each anchor maps to
// (/prefix-state). Token IDs never leave the agent: they are reversible to
// text with the model's public tokenizer, block hashes are not.

// responseTokenEngine is implemented by engines that return a prompt's token
// IDs in the response when asked (vLLM: return_token_ids).
type responseTokenEngine interface {
	promptTokensInResponse()
}

// tokenSource is how the agent learns a served prompt's tokens.
type tokenSource int

const (
	// sourceResponse: the engine returns them in the response (vLLM).
	sourceResponse tokenSource = iota
	// sourceBackground: the agent tokenizes the request after forwarding it,
	// off the request path (SGLang, llama.cpp).
	sourceBackground
	// sourceText: no tokens; the agent reports the text anchors it served.
	sourceText
)

// prefixState is the agent's prefix-aware routing state.
type prefixState struct {
	keys       prefixhash.Keys
	source     tokenSource
	startToken int           // -1: unknown, only the whole prompt is reported
	bgSlots    chan struct{} // bounds background tokenizations

	mu      sync.Mutex
	nextSeq uint64
	outbox  []outboxEntry // oldest first, at most prefixOutboxCap
}

type outboxEntry struct {
	seq   uint64
	entry prefixServedEntry
}

// prefixServedEntry mirrors the router's /prefix-state entry. Text entries
// carry anchors only (the engine gave no tokens).
type prefixServedEntry struct {
	Anchors []uint64 `json:"anchors"`
	Ends    []int    `json:"ends,omitempty"`
	Blocks  []uint64 `json:"blocks,omitempty"`
	Text    bool     `json:"text,omitempty"`
}

const (
	prefixOutboxCap    = 4096
	prefixBatchMax     = 1024
	prefixPushEvery    = 100 * time.Millisecond
	prefixProbeTimeout = 10 * time.Second
	prefixBgTokenize   = 2 // background tokenizations at once; more are skipped
	prefixBgTimeout    = 30 * time.Second
)

// prefixHashSecret is the key of the block hashes, the router's: the
// prefix-hash key, or the JWT secret as before. Nil with a signed agent
// token and no prefix-hash key: the agent then reports no prefix.
func (a *Agent) prefixHashSecret() []byte {
	switch {
	case a.cfg.PrefixHashKey != "":
		return []byte(a.cfg.PrefixHashKey)
	case a.cfg.SignedAgentTokens():
		return nil
	}
	return []byte(a.cfg.JWTSecret)
}

// initPrefix sets up prefix reporting for a chat agent: how it learns the
// prompts' tokens, and the model's message-start token. It also starts the
// KV-event subscriber when an endpoint is configured.
func (a *Agent) initPrefix() {
	secret := a.prefixHashSecret()
	if len(secret) == 0 || !a.servesChat() {
		return
	}
	st := &prefixState{keys: prefixhash.DeriveKeys(secret), startToken: -1, source: sourceText, bgSlots: make(chan struct{}, prefixBgTokenize)}
	_, inResponse := a.engine.(responseTokenEngine)
	_, tokenizer := a.engine.(chatTokenizer)
	switch {
	case inResponse:
		st.source = sourceResponse
	case tokenizer:
		st.source = sourceBackground
	}
	ctx, cancel := context.WithTimeout(context.Background(), prefixProbeTimeout)
	defer cancel()
	// return_token_ids is added to client requests: make sure the engine
	// accepts it and answers with the prompt's tokens, or an engine that
	// rejects unknown fields would fail every request.
	if st.source == sourceResponse {
		if err := probePromptTokenIDs(ctx, a.cfg.BackendURL, a.httpClient, a.cfg.Model); err != nil {
			st.source = sourceText
			if tokenizer {
				st.source = sourceBackground
			}
			log.Warnf("prefix-aware routing: the engine does not return prompt token IDs (%v); requests are forwarded untouched and prompts are tokenized in the background", err)
		}
	}
	if pr, ok := a.engine.(messageStartProber); ok && st.source != sourceText {
		if t, err := pr.MessageStartToken(ctx, a.cfg.BackendURL, a.httpClient, a.cfg.Model); err == nil {
			st.startToken = t
		} else {
			log.Infof("prefix-aware routing: no message-start token found (%v); only whole prompts are reported", err)
		}
	}
	a.prefix = st
	if ep := a.cfg.KVEventsEndpoint; ep != "" && st.source != sourceText {
		if !isLocalEndpoint(ep) {
			if !a.cfg.KVEventsAllowRemote {
				log.Errorf("kv events: %s is not a loopback address or a Unix socket; refusing it (the events carry prompt token IDs and the socket has no authentication). Use 127.0.0.1 or ipc://, or --kv-events-allow-remote for an address only this pod reaches", ep)
				return
			}
			log.Warnf("kv events: %s is not a loopback address (allowed by --kv-events-allow-remote); it must not be reachable from other hosts", ep)
		}
		a.kv = newKVMirror(st.keys, a.cfg.Model)
		go a.runKVEvents(ep)
	}
}

// probePromptTokenIDs sends a one-token chat request with return_token_ids
// and checks the answer carries prompt_token_ids.
func probePromptTokenIDs(ctx context.Context, baseURL string, httpClient *http.Client, model string) error {
	body, _ := json.Marshal(map[string]any{
		"model": model, "messages": []map[string]string{{"role": "user", "content": "ping"}},
		"max_tokens": 1, "return_token_ids": true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var out tokenIDsReply
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return errors.New(domain.DescribeDecodeError(err)) // a decode error quotes the response
	}
	if len(out.PromptTokenIDs) == 0 {
		return fmt.Errorf("no prompt_token_ids in the response")
	}
	return nil
}

// add queues one served prompt for every router.
func (s *prefixState) add(e prefixServedEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSeq++
	s.outbox = append(s.outbox, outboxEntry{seq: s.nextSeq, entry: e})
	if len(s.outbox) > prefixOutboxCap {
		s.outbox = append(s.outbox[:0], s.outbox[len(s.outbox)-prefixOutboxCap:]...)
	}
}

// since returns up to prefixBatchMax entries after seq, and the seq of the last.
func (s *prefixState) since(seq uint64) ([]prefixServedEntry, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []prefixServedEntry
	last := seq
	size := 0
	for _, o := range s.outbox {
		if o.seq <= seq {
			continue
		}
		n := len(o.entry.Anchors) + len(o.entry.Ends) + len(o.entry.Blocks)
		if len(out) > 0 && size+n > prefixhash.MaxBatchHashes {
			break // the rest goes in the next batch
		}
		out = append(out, o.entry)
		size += n
		last = o.seq
		if len(out) == prefixBatchMax {
			break
		}
	}
	return out, last
}

// runPrefixStatePusher sends what this agent served to one router every
// prefixPushEvery, until done or stop. A failed batch is sent again on the
// next tick; entries that fall out of the bounded outbox meanwhile are lost
// (they are hints).
func (a *Agent) runPrefixStatePusher(rs *routerSession, done <-chan struct{}) {
	if a.prefix == nil {
		return
	}
	t := time.NewTicker(prefixPushEvery)
	defer t.Stop()
	var cursor, kvCursor uint64
	// A new session: the router does not know this agent's cache yet. Every
	// snapshot waits a random delay, so the agents of a site do not all send
	// theirs at once when a router restarts.
	needSnapshot, snapshotAt := true, time.Now().Add(snapshotJitter())
	var lastWarn time.Time
	for {
		select {
		case <-t.C:
			batch, last := a.prefix.since(cursor)
			var kv *kvPayload
			if a.kv != nil {
				p, ok := a.kv.since(kvCursor)
				if len(p.Stored)+len(p.Removed) > prefixhash.MaxKVBlocks {
					ok = false // too many changes for one batch: send the state instead
				}
				if !ok && !needSnapshot {
					needSnapshot, snapshotAt = true, time.Now().Add(snapshotJitter())
				}
				switch {
				case needSnapshot && time.Now().Before(snapshotAt):
					p = kvPayload{} // not yet: changes wait for the snapshot
				case needSnapshot:
					p = a.kv.snapshot()
				}
				if p.Snapshot || p.Cleared || len(p.Stored) > 0 || len(p.Removed) > 0 {
					kv = &p
				}
			}
			if len(batch) == 0 && kv == nil {
				continue
			}
			err := a.pushPrefixState(rs, batch, kv)
			if errors.Is(err, errKVGap) {
				needSnapshot, snapshotAt = true, time.Now().Add(snapshotJitter())
				cursor = last // the served entries were taken
				continue
			}
			if err != nil {
				// Sent again next tick. A router that keeps refusing (a
				// batch it cannot take) would otherwise fail silently.
				if now := time.Now(); now.Sub(lastWarn) >= time.Minute {
					lastWarn = now
					log.Warnf("prefix-state push to router %s: %v (sent again every %s)", rs.addr, err, prefixPushEvery)
				}
				continue
			}
			cursor = last
			if kv != nil {
				kvCursor, needSnapshot = kv.To, false
			}
		case <-done:
			return
		case <-a.stopCh:
			return
		}
	}
}

// errKVGap is the router's answer to cache changes it cannot apply in order:
// the next batch must be a snapshot.
var errKVGap = errors.New("router needs a cache snapshot")

func (a *Agent) pushPrefixState(rs *routerSession, batch []prefixServedEntry, kv *kvPayload) error {
	body, err := json.Marshal(struct {
		Served []prefixServedEntry `json:"served,omitempty"`
		KV     *kvPayload          `json:"kv,omitempty"`
	}{batch, kv})
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, "http://router/prefix-state", bytes.NewReader(body))
	if err != nil {
		return err
	}
	// The session goes in a header: the router authenticates and rate-limits
	// the batch before it reads the body.
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+rs.sessionToken())
	resp, err := rs.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusConflict {
		return errKVGap
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

// prefixRequest is the prefix work of one chat request.
type prefixRequest struct {
	anchors   []uint64
	messages  int    // logical messages of the request
	genPrompt bool   // the template appends a generation prompt
	scope     string // the request's cache salt, if any
	strip     bool   // the agent asked for the tokens: remove them from the response

	once sync.Once
}

// requestFlags are the request fields the agent reads for prefix reporting.
type requestFlags struct {
	ReturnTokenIDs       *bool  `json:"return_token_ids"`
	AddGenerationPrompt  *bool  `json:"add_generation_prompt"`
	ContinueFinalMessage *bool  `json:"continue_final_message"`
	CacheSalt            string `json:"cache_salt"`
}

// preparePrefix decides whether to report this request's prompt and, if the
// client did not ask for token IDs itself, adds return_token_ids to the body.
// It returns the body to forward and the request's prefix work (nil: none).
func (a *Agent) preparePrefix(header string, req *domain.ChatRequest) ([]byte, *prefixRequest) {
	if a.prefix == nil || header == "" {
		return req.RawBytes.Bytes(), nil
	}
	anchors, err := prefixhash.DecodeAnchors(header)
	if err != nil || len(anchors) == 0 {
		return req.RawBytes.Bytes(), nil
	}
	n := len(req.Messages)
	if domain.SystemText(req) != "" {
		n++
	}
	if n != len(anchors) {
		return req.RawBytes.Bytes(), nil // truncated anchors: nothing reliable to report
	}
	var f requestFlags
	_ = json.Unmarshal(req.RawBytes.Bytes(), &f)
	pr := &prefixRequest{
		anchors:   anchors,
		messages:  n,
		genPrompt: (f.AddGenerationPrompt == nil || *f.AddGenerationPrompt) && (f.ContinueFinalMessage == nil || !*f.ContinueFinalMessage),
		scope:     f.CacheSalt,
	}
	if a.prefix.source != sourceResponse {
		return req.RawBytes.Bytes(), pr
	}
	if f.ReturnTokenIDs != nil {
		if !*f.ReturnTokenIDs {
			return req.RawBytes.Bytes(), nil // the client asked not to get them: respect it
		}
		return req.RawBytes.Bytes(), pr // the client wants them: read, do not strip
	}
	body := bytes.TrimLeft(req.RawBytes.Bytes(), " \t\r\n")
	if len(body) == 0 || body[0] != '{' {
		return req.RawBytes.Bytes(), nil
	}
	out := make([]byte, 0, len(body)+24)
	out = append(out, `{"return_token_ids":true`...)
	if rest := bytes.TrimLeft(body[1:], " \t\r\n"); len(rest) > 0 && rest[0] != '}' {
		out = append(out, ',')
	}
	out = append(out, body[1:]...)
	pr.strip = true
	return out, pr
}

// served is called once a request was served: engines that do not return
// tokens are handled here, off the request path.
func (a *Agent) served(pr *prefixRequest, body []byte) {
	if pr == nil {
		return
	}
	switch a.prefix.source {
	case sourceText:
		a.prefix.add(prefixServedEntry{Anchors: pr.anchors, Text: true})
	case sourceBackground:
		select {
		case a.prefix.bgSlots <- struct{}{}:
		default:
			return // busy: skip this one, it is a hint
		}
		go func() {
			defer func() { <-a.prefix.bgSlots }()
			ctx, cancel := context.WithTimeout(context.Background(), prefixBgTimeout)
			defer cancel()
			if toks, err := a.engine.(chatTokenizer).TokenizeChat(ctx, a.cfg.BackendURL, a.httpClient, a.cfg.Model, body); err == nil {
				a.learn(pr, toks)
			}
		}()
	}
}

// learn hashes a prompt's tokens and queues what it maps to. Once per request.
func (a *Agent) learn(pr *prefixRequest, tokens []int) {
	pr.once.Do(func() {
		blocks := a.prefix.keys.Blocks(a.cfg.Model, pr.scope, tokens)
		if len(blocks) == 0 {
			return
		}
		var ends []int
		if a.prefix.startToken >= 0 {
			ends = prefixhash.MessageEnds(tokens, a.prefix.startToken, pr.messages, pr.genPrompt)
		}
		if ends == nil {
			// Only the whole prompt is known: the next turn of the conversation
			// starts with these tokens.
			ends = make([]int, pr.messages)
			ends[pr.messages-1] = len(blocks)
		}
		a.prefix.add(prefixServedEntry{Anchors: pr.anchors, Ends: ends, Blocks: blocks})
		if a.kv != nil {
			a.kv.resolve(tokens, pr.scope)
		}
	})
}

// handleTokenFields reads the prompt's token IDs from one response body or
// SSE data line (once per request) and, when the agent asked for them,
// removes every token-ID field from it. It fails closed: when a token-ID
// field is there but cannot be removed (a malformed or truncated value), it
// returns false and the caller must not forward b.
func (a *Agent) handleTokenFields(pr *prefixRequest, b []byte) ([]byte, bool) {
	if v, ok := tokenField(b, `"prompt_token_ids"`); ok {
		var toks []int
		if json.Unmarshal(v, &toks) == nil && len(toks) > 0 {
			a.learn(pr, toks)
		}
	}
	if !pr.strip {
		return b, true
	}
	for _, key := range []string{`"prompt_token_ids"`, `"token_ids"`} {
		for memberIndex(b, key) >= 0 {
			nb := removeField(b, key)
			if len(nb) == len(b) {
				return nil, false
			}
			b = nb
		}
	}
	return b, true
}

// tokenField returns the raw value of the first JSON object member named key
// (quoted) in b. In JSON a quote inside a string is escaped, so an unescaped
// `"key":` is always a member name.
func tokenField(b []byte, key string) ([]byte, bool) {
	i := memberIndex(b, key)
	if i < 0 {
		return nil, false
	}
	start, end := valueBounds(b, i+len(key))
	if start < 0 {
		return nil, false
	}
	return b[start:end], true
}

// removeField removes the first member named key (quoted) and its value from
// b, with its separating comma. b is returned unchanged when key is absent.
func removeField(b []byte, key string) []byte {
	i := memberIndex(b, key)
	if i < 0 {
		return b
	}
	_, end := valueBounds(b, i+len(key))
	if end < 0 {
		return b
	}
	// Drop the comma before the member, or else the one after it.
	from, to := i, end
	j := from - 1
	for j >= 0 && isSpace(b[j]) {
		j--
	}
	if j >= 0 && b[j] == ',' {
		from = j
	} else {
		k := to
		for k < len(b) && isSpace(b[k]) {
			k++
		}
		if k < len(b) && b[k] == ',' {
			to = k + 1
		}
	}
	out := make([]byte, 0, len(b)-(to-from))
	out = append(out, b[:from]...)
	return append(out, b[to:]...)
}

// memberIndex finds key (quoted) used as an object member name in b.
func memberIndex(b []byte, key string) int {
	off := 0
	for {
		i := bytes.Index(b[off:], []byte(key))
		if i < 0 {
			return -1
		}
		i += off
		j := i + len(key)
		for j < len(b) && isSpace(b[j]) {
			j++
		}
		if (i == 0 || b[i-1] != '\\') && j < len(b) && b[j] == ':' {
			return i
		}
		off = i + 1
	}
}

// valueBounds returns where the JSON value after the member name ending at i
// starts and ends, or -1 when it is malformed or cut off.
func valueBounds(b []byte, i int) (int, int) {
	for i < len(b) && (isSpace(b[i]) || b[i] == ':') {
		i++
	}
	end := skipValue(b, i)
	if end < 0 {
		return -1, -1
	}
	return i, end
}

// skipValue returns the index just past the JSON value starting at i, or -1.
func skipValue(b []byte, i int) int {
	if i >= len(b) {
		return -1
	}
	switch b[i] {
	case '"':
		for j := i + 1; j < len(b); j++ {
			switch b[j] {
			case '\\':
				j++
			case '"':
				return j + 1
			}
		}
		return -1
	case '[', '{':
		depth := 0
		for j := i; j < len(b); j++ {
			switch b[j] {
			case '"':
				k := skipValue(b, j)
				if k < 0 {
					return -1
				}
				j = k - 1
			case '[', '{':
				depth++
			case ']', '}':
				if depth--; depth == 0 {
					return j + 1
				}
			}
		}
		return -1
	default: // number, true, false, null
		j := i
		for j < len(b) && !isSpace(b[j]) && b[j] != ',' && b[j] != '}' && b[j] != ']' {
			j++
		}
		if j == i || j == len(b) {
			return -1 // empty, or cut off before the enclosing object ends
		}
		return j
	}
}

func isSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// tokenFieldWriter filters an SSE stream line by line through
// Agent.handleTokenFields before it reaches dst.
type tokenFieldWriter struct {
	a   *Agent
	pr  *prefixRequest
	dst io.Writer
	buf []byte
}

func (w *tokenFieldWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		line := w.buf[:i+1]
		if bytes.HasPrefix(line, []byte("data:")) {
			line = w.filter(line)
		}
		if _, err := w.dst.Write(line); err != nil {
			return 0, err
		}
		w.buf = append(w.buf[:0], w.buf[i+1:]...)
	}
}

// flush writes what is left of an unterminated last line.
func (w *tokenFieldWriter) flush() {
	if len(w.buf) == 0 {
		return
	}
	line := w.buf
	if bytes.HasPrefix(line, []byte("data:")) {
		line = w.filter(line)
	}
	w.dst.Write(line) //nolint:errcheck
	w.buf = nil
}

// filter passes one SSE data line through handleTokenFields and drops it
// when its token IDs cannot be removed.
func (w *tokenFieldWriter) filter(line []byte) []byte {
	out, ok := w.a.handleTokenFields(w.pr, line)
	if !ok {
		log.Warnf("prefix: dropped a stream chunk whose token IDs could not be removed")
		return nil
	}
	return out
}

// snapshotJitter is the random delay before a cache snapshot, up to 2 s.
func snapshotJitter() time.Duration {
	return time.Duration(mrand.Int64N(int64(2 * time.Second)))
}

// tokenFieldWriter holds a partial line of the stream (buf): printed with
// fmt, it shows its type name only (domain.FormatRedacted), as a value or a
// pointer.
func (tokenFieldWriter) Format(f fmt.State, _ rune) { domain.FormatRedacted(f, "tokenFieldWriter") }
func (tokenFieldWriter) String() string             { return domain.RedactedStruct("tokenFieldWriter") }
