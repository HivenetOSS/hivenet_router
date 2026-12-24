// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package e2e

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hivenet_router/internal/config"
)

// bigAnswerBackend answers a chat with far more than a connection buffers:
// a stream of chunks of 16 KiB, or one JSON body of the same total, at once.
func bigAnswerBackend(t *testing.T, total int) *httptest.Server {
	t.Helper()
	pad := strings.Repeat("x", 16<<10)
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			for sent := 0; sent < total; sent += len(pad) {
				if _, err := fmt.Fprintf(w, "data: {\"id\":\"c\",\"object\":\"chat.completion.chunk\",\"model\":%q,\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", stubModel, pad); err != nil {
					return
				}
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
			fmt.Fprint(w, "data: [DONE]\n\n") //nolint:errcheck
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":"c","object":"chat.completion","created":1,"model":%q,"choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":5,"total_tokens":8}}`, //nolint:errcheck
			stubModel, strings.Repeat(pad, total/len(pad)))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// A client that sends its request body too slowly gets 408 and is not load:
// it is never counted in hivenet_requests_in_flight, which an autoscaler
// reads, and it does not hold a drain. Without the limit it stayed in flight
// for as long as it liked.
func TestSlowClient_BodyNotSentInTimeIsEnded(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	backend := startStubBackend(t)
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) { c.ClientBodyTimeout = 700 * time.Millisecond }})
	base, r, _ := launchRouter(t, cfg)
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	waitFor(t, 15*time.Second, "agent healthy", func() bool { return modelHealthy(base) })
	metricsURL := "http://127.0.0.1" + cfg.MetricsPort + "/metrics"
	const gauge = "hivenet_requests_in_flight "

	body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":%q}]}`, stubModel, strings.Repeat("a", 2000))
	const n = 10
	var conns []net.Conn
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() }) //nolint:errcheck
		conns = append(conns, c)
		// The headers and the first 20 bytes of the body, then nothing.
		fmt.Fprintf(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body[:20]) //nolint:errcheck
	}
	waitFor(t, 2*time.Second, "the uploads are in progress", func() bool { return r.InferenceInFlight() == n })
	if got := metricLine(metricsURL, gauge); got != gauge+"0" {
		t.Fatalf("%q while %d bodies are still being sent, want 0: they are not load yet", got, n)
	}

	for i, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		status, err := bufio.NewReader(c).ReadString('\n')
		if err != nil || !strings.Contains(status, " 408 ") {
			t.Fatalf("connection %d: %q (%v), want 408", i, strings.TrimSpace(status), err)
		}
	}
	waitFor(t, 3*time.Second, "nothing left in progress", func() bool { return r.InferenceInFlight() == 0 })

	start := time.Now()
	r.Drain(context.Background(), 0, time.Minute)
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("Drain took %v after the slow uploads were ended, want about a second", d)
	}
}

// A client that stops reading its answer has it ended after the write
// timeout, for a stream and for a single large body: the request leaves the
// in-flight count instead of staying there for ever.
func TestSlowClient_AnswerNotReadIsEnded(t *testing.T) {
	answerNotReadIsEnded(t, nil)
}

// The same on a router with a separate admin listener, as a pool of routers
// runs: that listener rebuilds the handler of the HTTP API port, and the
// write timeout must still be part of it.
func TestSlowClient_AnswerNotReadIsEnded_WithAdminListener(t *testing.T) {
	answerNotReadIsEnded(t, func(c *config.Config) { c.AdminAddr = fmt.Sprintf("127.0.0.1:%d", freePort(t)) })
}

func answerNotReadIsEnded(t *testing.T, more func(*config.Config)) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping e2e stack in -short mode")
	}
	t.Setenv("HIVENET_ROUTER_ALLOW_INSECURE_ADMIN", "true")
	backend := bigAnswerBackend(t, 32<<20)
	cfg := routerConfig(t, routerOpts{Mutate: func(c *config.Config) {
		c.ClientWriteTimeout = time.Second
		c.RequestTimeout = time.Minute
		if more != nil {
			more(c)
		}
	}})
	base, r, _ := launchRouter(t, cfg)
	startAgent(t, cfg, backend.URL, filepath.Join(t.TempDir(), "agent.key"))
	waitFor(t, 15*time.Second, "agent healthy", func() bool { return modelHealthy(base) })

	for _, stream := range []bool{true, false} {
		c, err := net.Dial("tcp", strings.TrimPrefix(base, "http://"))
		if err != nil {
			t.Fatal(err)
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetReadBuffer(4096)
		}
		body := fmt.Sprintf(`{"model":%q,"stream":%v,"messages":[{"role":"user","content":"hi"}]}`, stubModel, stream)
		fmt.Fprintf(c, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body) //nolint:errcheck
		// The client never reads.
		waitFor(t, 5*time.Second, "the request is in flight", func() bool { return r.InferenceInFlight() == 1 })
		start := time.Now()
		waitFor(t, 15*time.Second, fmt.Sprintf("the answer nobody reads is ended (stream=%v)", stream), func() bool { return r.InferenceInFlight() == 0 })
		t.Logf("stream=%v: ended %v after the client stopped reading", stream, time.Since(start).Round(100*time.Millisecond))
		c.Close() //nolint:errcheck
	}

	// A client that reads is not affected, however long the answer.
	resp, err := http.Post(base+"/v1/chat/completions", "application/json",
		strings.NewReader(fmt.Sprintf(`{"model":%q,"stream":true,"messages":[{"role":"user","content":"hi"}]}`, stubModel)))
	if err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	resp.Body.Close() //nolint:errcheck
	if err != nil || n < 32<<20 {
		t.Fatalf("a client that reads got %d bytes (%v), want the whole 32 MiB stream", n, err)
	}
}
