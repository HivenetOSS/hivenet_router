// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	p2phttp "github.com/libp2p/go-libp2p/p2p/http"

	"hivenet_router/internal/domain"
)

// agentNewStreamTimeout bounds opening a libp2p stream to an agent, matching
// p2phttp.DefaultNewStreamTimeout.
const agentNewStreamTimeout = 10 * time.Second

// cancellableAgentTransport is p2phttp's stream client with one addition: it
// closes the libp2p stream when the request context is canceled. p2phttp's
// streamRoundTripper only applies the context's deadline, so a plain cancel
// (a client disconnecting) left the stream open and the backend generating
// until the full response arrived.
type cancellableAgentTransport struct {
	streamHost host.Host
	server     peer.ID
	prefix     string
}

// RoundTrip sends r to the agent over a fresh libp2p stream and aborts that
// stream when r's context ends.
func (t *cancellableAgentTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	if t.prefix != "" && !strings.HasPrefix(req.URL.Path, t.prefix) {
		req.URL.Path = t.prefix + req.URL.Path
	}
	if t.prefix != "" && req.URL.RawPath != "" && !strings.HasPrefix(req.URL.RawPath, t.prefix) {
		req.URL.RawPath = t.prefix + req.URL.RawPath
	}

	ctx := req.Context()
	newStreamCtx, cancel := context.WithTimeout(ctx, agentNewStreamTimeout)
	s, err := t.streamHost.NewStream(newStreamCtx, t.server, p2phttp.ProtocolIDForMultistreamSelect)
	cancel()
	if err != nil {
		return nil, err
	}

	// p2phttp does not watch the request context after the stream is open.
	// Closing the stream on cancellation is what stops the agent's request
	// (and the backend generation behind it) when the caller leaves.
	stop := context.AfterFunc(ctx, func() { _ = s.Reset() })

	req.Header.Add("connection", "close")
	go func() {
		// Do not half-close the write side after the request: p2phttp's server
		// listener ignores EOF, so a half-close would make its background read
		// return immediately and stop watching the stream. Leaving it open lets
		// a Reset from the cancellation watcher cancel the agent's request.
		// A failed write does not reset the stream either: the agent may already
		// have answered, and a reset would drop that response. The read below
		// returns whatever the agent sent, or its error.
		_ = req.Write(s)
		if req.Body != nil {
			_ = req.Body.Close()
		}
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = s.SetReadDeadline(deadline)
	}
	resp, err := http.ReadResponse(bufio.NewReader(s), req)
	if err != nil {
		stop()
		// Reset, not Close: the agent is still serving this request, and only
		// a reset tells it to stop.
		_ = s.Reset()
		return nil, err
	}
	resp.Body = &agentResponseBody{ReadCloser: resp.Body, stream: s, stop: stop}
	return resp, nil
}

// agentResponseBody closes the libp2p stream (and stops the cancellation
// watcher) when the response body is closed.
type agentResponseBody struct {
	io.ReadCloser
	stream network.Stream
	stop   func() bool
}

func (b *agentResponseBody) Close() error {
	b.stop()
	err := b.ReadCloser.Close()
	if cerr := b.stream.Close(); err == nil {
		err = cerr
	}
	return err
}

// agentHTTPClient builds an HTTP client that forwards to the agent's inference
// handler over libp2p and cancels the stream when the request context ends.
// The protocol path prefix comes from the agent's advertised protocol
// metadata, the same source p2phttp's NamespacedClient reads.
func (p *RequestProcessor) agentHTTPClient(agent *domain.Agent) (*http.Client, error) {
	prefix, err := p.agentProtocolPrefix(inferenceProtocolID, agent.ID)
	if err != nil {
		return nil, err
	}
	return &http.Client{Transport: &cancellableAgentTransport{
		streamHost: p.httpHost.StreamHost,
		server:     agent.ID,
		prefix:     prefix,
	}}, nil
}

// agentProtocolPrefix returns the HTTP path prefix an agent advertises for
// protoID, priming p2phttp's peer metadata cache if needed.
func (p *RequestProcessor) agentProtocolPrefix(protoID protocol.ID, id peer.ID) (string, error) {
	if meta, ok := p.httpHost.GetPeerMetadata(id); ok {
		if pm, ok := meta[protoID]; ok && pm.Path != "" {
			return strings.TrimSuffix(pm.Path, "/"), nil
		}
	}
	// Building a namespaced client fetches /.well-known/libp2p and caches the
	// metadata; the client itself is not used, only the lookup it primes.
	if _, err := p.httpHost.NamespacedClient(protoID, peer.AddrInfo{ID: id}); err != nil {
		return "", err
	}
	meta, ok := p.httpHost.GetPeerMetadata(id)
	if !ok {
		return "", fmt.Errorf("no protocol metadata for agent %s", id)
	}
	pm, ok := meta[protoID]
	if !ok || pm.Path == "" {
		return "", fmt.Errorf("protocol %s not advertised by agent %s", protoID, id)
	}
	return strings.TrimSuffix(pm.Path, "/"), nil
}
