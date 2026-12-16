// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"hivenet_router/internal/domain"
)

// NIMEngine implements Engine for NVIDIA NIM.
//
// A NIM container is a profile layer over an inference engine: a vLLM-backed
// profile and an SGLang-backed profile. Through the NIM proxy, GET /version
// answers only on the vLLM profile (/server_info is not exposed at all — the
// SGLang process serves it inside the container, on port 8001), so NIMEngine
// detects the profile from /version and the engine-prefixed series on
// /v1/metrics once /v1/health/ready answers (WaitForReady; the delegating
// methods never probe), then delegates everything else to VLLMEngine or SGLangEngine,
// so NIM inherits token-precise prefix routing, KV events, the cache salt,
// version reporting and future engine work. Only the paths where NIM differs
// from the engines are handled here: readiness on /v1/health/ready, metrics
// on /v1/metrics, and the NIM release on /v1/version. The release is logged,
// never reported as the engine version: the router's cache-salt gates are
// written against the engine version.
type NIMEngine struct {
	mu sync.Mutex
	// backend is the detected profile's engine (VLLMEngine or SGLangEngine),
	// set only by WaitForReady, and only from a positive detection signal.
	// Until then (and for a caller that never ran WaitForReady) the delegating
	// methods fall back to a vLLM engine they do not cache.
	backend Engine
	profile string
	// redetect is set when a readiness check fails, so the next successful
	// one detects the profile again: a container restarted with another
	// profile must not keep the old delegate.
	redetect bool

	// sglangMetricsBackend preserves the SGLang parser's monotonic counters
	// even when the metrics poller scrapes before profile resolution.
	sglangMetricsBackend *SGLangEngine

	// defaultProfileOnce logs the vLLM-profile assumption once, when a ready
	// NIM serves neither /version nor a /v1/metrics series that identifies the
	// profile.
	defaultProfileOnce sync.Once
	// unknownMetricsOnce guards the unknown-profile debug log so the metrics
	// poller emits it once per engine instance instead of every scrape.
	unknownMetricsOnce sync.Once
	// nimReleaseOnce logs the NIM release once, at the first version read.
	nimReleaseOnce sync.Once
	// sglangNoVersionOnce logs once that the SGLang profile reports no engine
	// version through the NIM proxy.
	sglangNoVersionOnce sync.Once
}

// Profile names, as detected from the NIM container.
const (
	nimProfileVLLM   = "vllm"
	nimProfileSGLang = "sglang"
)

func (e *NIMEngine) Name() string { return "nim" }

// resolveBackend returns the backend engine and the detected profile. It
// never probes the container: detection runs only in WaitForReady, so a
// container that gives no signal costs nothing per proxied request. It returns
// the cached backend, or, when detection has found nothing yet, a vLLM engine
// that is not cached (the vLLM profile is the assumed default).
func (e *NIMEngine) resolveBackend() (Engine, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.backend != nil {
		return e.backend, e.profile
	}
	return &VLLMEngine{}, nimProfileVLLM
}

// detectProfile identifies the NIM profile from the signals the NIM proxy
// serves: GET /version answers with a version only on the vLLM profile;
// otherwise the first engine-prefixed sample on /v1/metrics names it (vllm: or
// sglang:). It reports false when neither signal is present, which the caller
// must not cache: a ready NIM that serves no signal yet may serve one later.
func detectProfile(ctx context.Context, baseURL string, httpClient *http.Client) (string, bool) {
	if _, err := readVersionField(ctx, httpClient, baseURL+"/version", "version"); err == nil {
		return nimProfileVLLM, true
	}
	switch family := scrapeMetricsFamily(ctx, baseURL, httpClient); {
	case strings.HasPrefix(family, "vllm:"):
		return nimProfileVLLM, true
	case strings.HasPrefix(family, "sglang:"):
		return nimProfileSGLang, true
	}
	return "", false
}

// detectAndStore runs profile detection and caches a positive result. The
// probe spans up to two HTTP calls and runs outside e.mu; the result is stored
// under the lock, unless a concurrent caller already resolved the backend.
func (e *NIMEngine) detectAndStore(ctx context.Context, baseURL string, httpClient *http.Client) {
	profile, ok := detectProfile(ctx, baseURL, httpClient)
	if !ok {
		e.mu.Lock()
		cached := e.backend != nil
		e.mu.Unlock()
		if cached {
			log.Debugf("nim profile: /version and the /v1/metrics series identify no engine profile after a restart; keeping the previous profile")
			return
		}
		e.defaultProfileOnce.Do(func() {
			log.Infof("nim profile: /version and the /v1/metrics series identify no engine profile; assuming the vLLM profile until one appears")
		})
		return
	}

	var probed Engine
	switch profile {
	case nimProfileSGLang:
		// The NIM proxy serves /tokenize (chat template applied to
		// messages) and 404s SGLang's /v1/tokenize, so the delegate points
		// its tokenize calls at /tokenize (see SGLangEngine.tokenizePath).
		probed = &SGLangEngine{tokenizePath: "/tokenize"}
	default:
		probed = &VLLMEngine{}
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.backend == nil || e.redetect {
		// Keep the existing delegate when the profile is unchanged: it may
		// carry state.
		if e.backend == nil || e.profile != profile {
			e.backend, e.profile = probed, profile
		}
		e.redetect = false
	}
}

// scrapeMetricsFamily GETs /v1/metrics and returns the first engine-prefixed
// sample name ("vllm:..." or "sglang:..."), or "" when the endpoint is
// unreachable or carries no engine series.
func scrapeMetricsFamily(ctx context.Context, baseURL string, httpClient *http.Client) string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/metrics", nil)
	if err != nil {
		return ""
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return ""
	}
	return engineMetricFamily(body)
}

// WaitForReady checks NIM's readiness on /v1/health/ready first. While the
// container loads, readiness answers 503 and /version and /v1/metrics answer
// 502 (or refuse the connection), so a failed check returns its error and runs
// no detection: nothing is decided before NIM is ready, and the agent's
// health checker keeps retrying. Once NIM is ready the profile is detected
// when nothing is cached yet or the last readiness check failed (a restarted
// container may serve another profile); a ready NIM that serves no signal
// stays uncached and is detected again by the next call. The profile is not
// probed on every successful call: /v1/metrics can be megabytes and the
// health checker ticks every couple of seconds.
func (e *NIMEngine) WaitForReady(ctx context.Context, baseURL string, httpClient *http.Client) error {
	if err := nimReady(baseURL, httpClient); err != nil {
		e.mu.Lock()
		e.redetect = true
		e.mu.Unlock()
		return err
	}
	e.mu.Lock()
	need := e.backend == nil || e.redetect
	e.mu.Unlock()
	if need {
		e.detectAndStore(ctx, baseURL, httpClient)
	}
	return nil
}

// nimReady GETs /v1/health/ready and errors unless it answers 200.
func nimReady(baseURL string, httpClient *http.Client) error {
	resp, err := httpClient.Get(baseURL + "/v1/health/ready")
	if err != nil {
		return fmt.Errorf("cannot reach NIM server: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("NIM health check failed: status %d", resp.StatusCode)
	}
	return nil
}

func (e *NIMEngine) DiscoverModels(ctx context.Context, baseURL string, httpClient *http.Client) ([]string, error) {
	backend, _ := e.resolveBackend()
	return backend.DiscoverModels(ctx, baseURL, httpClient)
}

// EngineVersion reports the backend engine's version, not the NIM release:
// the router's cache-salt gates compare the version an agent reports against
// engine thresholds (cachesalt.Support). The vLLM profile reads it from
// /version; the SGLang profile gets no engine version through the NIM proxy
// (/server_info is not exposed), so it reports an unknown version without
// error — which the router counts as a cache-salt gap on every path, never a
// detection failure. The NIM release is read once from /v1/version and
// logged alongside it.
func (e *NIMEngine) EngineVersion(ctx context.Context, baseURL string, httpClient *http.Client) (string, error) {
	backend, profile := e.resolveBackend()

	var v string
	if profile == nimProfileSGLang {
		e.sglangNoVersionOnce.Do(func() {
			log.Infof("nim: the SGLang profile reports no engine version through the NIM proxy; prefix-cache isolation is counted as unknown")
		})
	} else {
		vr, ok := backend.(VersionReporter)
		if !ok {
			return "", fmt.Errorf("nim profile %s does not report an engine version", profile)
		}
		var err error
		v, err = vr.EngineVersion(ctx, baseURL, httpClient)
		if err != nil {
			return "", err
		}
	}
	e.nimReleaseOnce.Do(func() {
		release, err := readVersionField(ctx, httpClient, baseURL+"/v1/version", "release")
		if err != nil {
			log.Debugf("nim version: /v1/version carries no release: %v", err)
			return
		}
		if v == "" {
			log.Infof("NIM release %s (engine %s version unknown)", release, backend.Name())
			return
		}
		log.Infof("NIM release %s (engine %s version %s)", release, backend.Name(), v)
	})
	return v, nil
}

func (e *NIMEngine) ForwardChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, req domain.ChatRequest, options ...EngineOption) ([]byte, http.Header, error) {
	backend, _ := e.resolveBackend()
	return backend.ForwardChat(ctx, baseURL, httpClient, model, req, options...)
}

// ScrapeMetrics implements MetricsProvider for NIM. NIM exposes its
// Prometheus text on /v1/metrics (not the engines' /metrics), produced by the
// backend engine: every sample is scanned for the first name in the engines'
// namespace (vllm:... or sglang:...), wherever it sits in the body, and the
// body is handed to that engine's parser, yielding the same BackendMetrics
// the engine itself would report; both profiles ship routing metrics, and on
// the SGLang profile the parse is stateful with the delegate, keeping its
// monotonic decode-seconds floor (the figure feeds the router's latency
// model, so a drop would distort routing). A body in neither family returns (nil, nil) —
// no borrowed or zero figures. The body is capped at 8 MiB; a non-200 status
// is an error, and scrape failures are non-fatal (the poller logs them and
// the heartbeat proceeds).
func (e *NIMEngine) ScrapeMetrics(ctx context.Context, baseURL string, httpClient *http.Client) (*domain.BackendMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/metrics", nil)
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: build request: %w", err)
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: GET /v1/metrics: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("nim ScrapeMetrics: /v1/metrics returned HTTP %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, fmt.Errorf("nim ScrapeMetrics: read /v1/metrics: %w", err)
	}

	switch family := engineMetricFamily(body); {
	case strings.HasPrefix(family, "vllm:"):
		return parseVLLMMetricsBody(bytes.NewReader(body))
	case strings.HasPrefix(family, "sglang:"):
		// Metrics can arrive before profile detection, so keep a dedicated
		// stateful parser rather than depending on the resolved backend.
		e.mu.Lock()
		sg := e.sglangMetricsBackend
		if sg == nil {
			sg = &SGLangEngine{}
			e.sglangMetricsBackend = sg
		}
		e.mu.Unlock()
		return parseSGLangMetrics(bytes.NewReader(body), sg)
	default:
		e.unknownMetricsOnce.Do(func() {
			log.Debugf("nim metrics: /v1/metrics carries no vllm: or sglang: series (unrecognized profile); routing metrics unavailable")
		})
		return nil, nil
	}
}

// engineMetricFamily scans every sample of a Prometheus text body — comment
// lines and unrelated families skipped — and returns the first metric name in
// the engines' namespace (vllm:... or sglang:...), or "" when none. The scan
// covers the whole body, because unrelated families (python_gc_*, process_*)
// can come before the first engine sample.
func engineMetricFamily(body []byte) string {
	for _, line := range bytes.Split(body, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		name := line
		if i := bytes.IndexAny(line, "{ \t"); i >= 0 {
			name = line[:i]
		}
		if s := string(name); strings.HasPrefix(s, "vllm:") || strings.HasPrefix(s, "sglang:") {
			return s
		}
	}
	return ""
}

// Warm delegates to the backend engine when it warms its model (the SGLang
// profile reports healthy before its first request has compiled the kernels
// it needs; the vLLM profile needs no warm-up), and is a no-op otherwise.
func (e *NIMEngine) Warm(ctx context.Context, baseURL string, httpClient *http.Client, model string) error {
	backend, _ := e.resolveBackend()
	if w, ok := backend.(Warmer); ok {
		return w.Warm(ctx, baseURL, httpClient, model)
	}
	return nil
}

// MessageStartToken implements messageStartProber by delegating to the
// backend engine (vLLM's /tokenize; the SGLang profile's /tokenize — the NIM
// proxy 404s SGLang's /v1/tokenize).
func (e *NIMEngine) MessageStartToken(ctx context.Context, baseURL string, httpClient *http.Client, model string) (int, error) {
	backend, profile := e.resolveBackend()
	if p, ok := backend.(messageStartProber); ok {
		return p.MessageStartToken(ctx, baseURL, httpClient, model)
	}
	return 0, fmt.Errorf("nim profile %s cannot probe the message-start token", profile)
}

// TokenizeChat implements chatTokenizer by delegating to the backend engine.
func (e *NIMEngine) TokenizeChat(ctx context.Context, baseURL string, httpClient *http.Client, model string, body []byte) ([]int, error) {
	backend, profile := e.resolveBackend()
	if t, ok := backend.(chatTokenizer); ok {
		return t.TokenizeChat(ctx, baseURL, httpClient, model, body)
	}
	return nil, fmt.Errorf("nim profile %s cannot tokenize a chat request", profile)
}

// promptTokensInResponse marks NIM as a candidate for prompt token IDs in the
// response (return_token_ids): the vLLM profile answers it, while the SGLang
// profile fails the probe and the agent falls back to background tokenization.
func (e *NIMEngine) promptTokensInResponse() {}
