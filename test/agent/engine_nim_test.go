// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

// Package agent_test — NIMEngine tests against an httptest backend. NIMEngine
// detects the profile from the signals the NIM proxy serves — GET /version
// answers only on the vLLM profile, otherwise the engine-prefixed series on
// /v1/metrics name it (the proxy 404s /server_info on every profile) — and
// delegates to that engine, so the tests pin the detection, the delegation
// and the NIM paths (/v1/health/ready, /v1/metrics, /v1/version).
package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"hivenet_router/internal/agent"
	"hivenet_router/internal/domain"
)

// nimVLLMBackend serves a NIM container backed by the vLLM profile: /version
// answers (only that profile does), and the given handler serves the rest.
func nimVLLMBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/version" {
			if h != nil {
				// Expose the probe to request trackers without letting them override
				// this helper's fixed version response.
				h(httptest.NewRecorder(), r)
			}
			io.WriteString(w, `{"version":"0.9.2"}`) //nolint:errcheck
			return
		}
		if h != nil {
			h(w, r)
		}
	})
}

// nimSGLangBackend serves a NIM container backed by the SGLang profile, as
// the proxy actually behaves: /version is a 404, /v1/metrics carries sglang:
// series (the detection signal), and /server_info is not exposed. The probe
// requests are passed to h first (the /version one through a throwaway
// recorder) so request trackers see them.
func nimSGLangBackend(t *testing.T, h http.HandlerFunc) (string, *http.Client) {
	t.Helper()
	return vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if h != nil && r.URL.Path == "/version" {
			h(httptest.NewRecorder(), r)
		}
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/v1/metrics":
			if h != nil {
				h(w, r)
			}
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		default:
			if h != nil {
				h(w, r)
			}
		}
	})
}

// nimProfileOf detects the profile against the fixture, then reports the
// delegate through the engine-named discovery error from a dead backend.
func nimProfileOf(t *testing.T, e *agent.NIMEngine, baseURL string, cl *http.Client) string {
	t.Helper()
	if err := e.WaitForReady(context.Background(), baseURL, cl); err != nil {
		t.Fatalf("WaitForReady on profile fixture: %v", err)
	}
	_, err := e.DiscoverModels(context.Background(), "http://127.0.0.1:1", cl)
	if err == nil {
		t.Fatal("DiscoverModels on a dead backend = nil error, want the engine's error")
	}
	switch {
	case strings.Contains(err.Error(), "SGLang"):
		return "sglang"
	case strings.Contains(err.Error(), "vLLM"):
		return "vllm"
	default:
		t.Fatalf("DiscoverModels on a dead backend = %v, want an engine-named error", err)
		return ""
	}
}

// TestNIM_ProfileDetection pins profile detection against the signals the NIM
// proxy actually serves (verified on NIM 2.1.7): GET /version answers with a
// version only on the vLLM profile; otherwise the first engine-prefixed
// sample on /v1/metrics names the profile; with neither signal the vLLM
// profile is assumed and logged once. /server_info is never used — the proxy
// 404s it on every profile, so probing it would loop the agent forever.
func TestNIM_ProfileDetection(t *testing.T) {
	t.Run("version answers, vLLM profile", func(t *testing.T) {
		var gets []string
		url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				gets = append(gets, r.URL.Path)
			}
		})
		if got := nimProfileOf(t, &agent.NIMEngine{}, url, cl); got != "vllm" {
			t.Errorf("profile = %q, want vllm", got)
		}
		if !strings.Contains(strings.Join(gets, " "), "/version") {
			t.Errorf("detection never probed /version on the fixture: %v", gets)
		}
		if got := strings.Join(gets, " "); strings.Contains(got, "/server_info") {
			t.Errorf("detection requested /server_info: %v", gets)
		}
	})
	t.Run("version 404 with an sglang sample, SGLang profile", func(t *testing.T) {
		var gets []string
		url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				gets = append(gets, r.URL.Path)
			}
		})
		if got := nimProfileOf(t, &agent.NIMEngine{}, url, cl); got != "sglang" {
			t.Errorf("profile = %q, want sglang", got)
		}
		if !strings.Contains(strings.Join(gets, " "), "/version") {
			t.Errorf("detection never probed /version on the fixture: %v", gets)
		}
		if got := strings.Join(gets, " "); strings.Contains(got, "/server_info") {
			t.Errorf("detection requested /server_info: %v", gets)
		}
		if got := strings.Join(gets, " "); !strings.Contains(got, "/v1/metrics") {
			t.Errorf("detection never scanned /v1/metrics: %v", gets)
		}
	})
	t.Run("no signal, vLLM assumed", func(t *testing.T) {
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/metrics" {
				io.WriteString(w, "# HELP python_gc_objects_collected_total GC\npython_gc_objects_collected_total{generation=\"0\"} 1\ngo_goroutines 42\n") //nolint:errcheck
			} else if r.URL.Path != "/v1/health/ready" {
				http.NotFound(w, r)
			}
		})
		e := &agent.NIMEngine{}
		// Detection does not fail: the agent registers as the vLLM profile.
		if err := e.WaitForReady(context.Background(), url, cl); err != nil {
			t.Fatalf("WaitForReady with no detection signal: %v", err)
		}
		if got := nimProfileOf(t, e, url, cl); got != "vllm" {
			t.Errorf("profile = %q, want vllm (assumed)", got)
		}
	})
}

// TestNIM_NameReadyAndDiscovery pins profile detection (vLLM profile), the
// NIM readiness path and delegated model discovery.
func TestNIM_NameReadyAndDiscovery(t *testing.T) {
	e := &agent.NIMEngine{}
	var gets []string
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		switch r.URL.Path {
		case "/v1/health/ready":
			w.WriteHeader(http.StatusOK)
		case "/v1/models":
			io.WriteString(w, `{"data":[{"id":"nvidia/model-a"},{"id":"nvidia/model-b"}]}`) //nolint:errcheck
		}
	})

	if got := e.Name(); got != "nim" {
		t.Errorf("Name() = %q, want nim", got)
	}
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	joined := strings.Join(gets, " ")
	if !strings.Contains(joined, "/version") || !strings.Contains(joined, "/v1/health/ready") {
		t.Errorf("WaitForReady requests = %v, want /version then /v1/health/ready", gets)
	}
	for _, p := range gets {
		if p == "/health" {
			t.Errorf("WaitForReady requested the engines' /health, want only NIM's /v1/health/ready: %v", gets)
		}
	}
	models, err := e.DiscoverModels(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("DiscoverModels: %v", err)
	}
	if len(models) != 2 || models[0] != "nvidia/model-a" || models[1] != "nvidia/model-b" {
		t.Errorf("DiscoverModels() = %v, want [nvidia/model-a nvidia/model-b]", models)
	}

	// Detection is remembered: a fresh backend that answers nothing but the
	// health check still reports ready (no second profile probe).
	url, cl = vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		} else {
			http.NotFound(w, r)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Errorf("WaitForReady after detection: %v", err)
	}

	// A not-ready NIM fails the readiness check, not the profile detection.
	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := (&agent.NIMEngine{}).WaitForReady(context.Background(), url, cl); err == nil || err.Error() != "NIM health check failed: status 503" {
		t.Errorf("WaitForReady(503) = %v, want NIM health check failed: status 503", err)
	}
}

// TestNIM_WaitForReady_SGLangProfile pins that a container whose proxy serves
// no /version but sglang: series on /v1/metrics is detected as the SGLang
// profile.
func TestNIM_WaitForReady_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/health/ready" {
			w.WriteHeader(http.StatusOK)
		}
	})
	if err := e.WaitForReady(context.Background(), url, cl); err != nil {
		t.Fatalf("WaitForReady: %v", err)
	}
	// Delegation to SGLangEngine: its discovery error names SGLang.
	_, err := e.DiscoverModels(context.Background(), "http://127.0.0.1:1", cl)
	if err == nil || !strings.Contains(err.Error(), "SGLang") {
		t.Errorf("DiscoverModels on a dead backend = %v, want an SGLang error (delegated)", err)
	}
}

// TestNIM_EngineVersion pins that the engine version comes from the engine
// endpoint, not the NIM release: the router's cache-salt gates compare
// against engine versions. The NIM release is only logged. The SGLang profile
// reports no engine version through the NIM proxy (/server_info is not
// exposed): an unknown version, without error.
func TestNIM_EngineVersion(t *testing.T) {
	t.Run("vllm profile", func(t *testing.T) {
		url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/version" {
				io.WriteString(w, `{"release":"2.1.7","openapi_spec":"..."}`) //nolint:errcheck
			}
		})
		got, err := (&agent.NIMEngine{}).EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "0.9.2" {
			t.Errorf("EngineVersion() = %q, want the vLLM version 0.9.2, not the NIM release 2.1.7", got)
		}
	})
	t.Run("sglang profile reports none", func(t *testing.T) {
		var gets []string
		url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				gets = append(gets, r.URL.Path)
			}
		})
		got, err := (&agent.NIMEngine{}).EngineVersion(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("EngineVersion: %v", err)
		}
		if got != "" {
			t.Errorf("EngineVersion() = %q, want an unknown (empty) version — the proxy exposes no /server_info", got)
		}
		if joined := strings.Join(gets, " "); strings.Contains(joined, "/server_info") {
			t.Errorf("EngineVersion requested /server_info: %v", gets)
		}
	})
}

// nimVLLMMetricsFixture reproduces the ordering a real vLLM /v1/metrics body
// has (verified on NIM 2.1.7): leading # HELP/# TYPE comments, python_gc_*
// and go_* series first, the first vllm: sample only around line 39.
const nimVLLMMetricsFixture = `# HELP python_gc_objects_collected_total Objects collected during GC
# TYPE python_gc_objects_collected_total counter
python_gc_objects_collected_total{generation="0"} 226
python_gc_objects_collected_total{generation="1"} 41
python_gc_objects_collected_total{generation="2"} 8
# HELP python_gc_uncollectable_objects Objects uncollectable during GC
# TYPE python_gc_uncollectable_objects counter
python_gc_uncollectable_objects{generation="0"} 0
python_gc_uncollectable_objects{generation="1"} 3
python_gc_uncollectable_objects{generation="2"} 0
# HELP go_goroutines Number of goroutines
# TYPE go_goroutines gauge
go_goroutines 128
# HELP go_info Information about the Go environment
# TYPE go_info gauge
go_info{version="go1.24.1"} 1
# HELP go_threads Number of OS threads created
# TYPE go_threads gauge
go_threads 31
# HELP go_gc_duration_seconds A summary of the pause duration of garbage collection cycles
# TYPE go_gc_duration_seconds summary
go_gc_duration_seconds{quantile="0"} 0
go_gc_duration_seconds{quantile="0.25"} 0
go_gc_duration_seconds{quantile="0.5"} 0
go_gc_duration_seconds{quantile="0.75"} 0
go_gc_duration_seconds{quantile="1"} 0
go_gc_duration_seconds_sum 3.45
go_gc_duration_seconds_count 200
# HELP python_info Python platform information
# TYPE python_info gauge
python_info{implementation="CPython",major="3",minor="12",patchlevel="3"} 1
# HELP process_start_time_seconds Start time of the process
# TYPE process_start_time_seconds gauge
process_start_time_seconds 1.735e+09
# HELP go_memstats_alloc_bytes Number of bytes allocated and still in use
go_memstats_alloc_bytes 1.5e+09
# HELP vllm:num_requests_running Number of requests currently running
# TYPE vllm:num_requests_running gauge
vllm:num_requests_running 3
vllm:num_requests_waiting 1
vllm:kv_cache_usage_perc 0.42
vllm:num_preemptions_total 7
vllm:cache_config_info{model_name="meta/llama-3.1-8b-instruct",kv_cache_size_tokens="3200"} 1
# HELP vllm:time_to_first_token_seconds Time to first token
# TYPE vllm:time_to_first_token_seconds histogram
vllm:time_to_first_token_seconds_bucket{le="0.1"} 0
vllm:time_to_first_token_seconds_bucket{le="0.5"} 5
vllm:time_to_first_token_seconds_bucket{le="1.0"} 10
vllm:time_to_first_token_seconds_bucket{le="+Inf"} 10
vllm:time_to_first_token_seconds_sum 3.0
vllm:time_to_first_token_seconds_count 10
`

// nimSGLangMetricsFixture reproduces the same real ordering for the SGLang
// profile (comments, python_gc_*, go_* first), with the is_streaming-variant
// TTFT histogram from engine_sglang_test.go: merged, le=0.5→3, le=1.0→7, sum
// 4.2, count 7; decode tokens 800−7 and decode seconds 9.8−4.2 = 5.6.
const nimSGLangMetricsFixture = `# HELP python_gc_objects_collected_total Objects collected during GC
# TYPE python_gc_objects_collected_total counter
python_gc_objects_collected_total{generation="0"} 226
# HELP go_goroutines Number of goroutines
# TYPE go_goroutines gauge
go_goroutines 96
# HELP go_threads Number of OS threads created
# TYPE go_threads gauge
go_threads 24
# HELP process_resident_memory_bytes Resident memory size
# TYPE process_resident_memory_bytes gauge
process_resident_memory_bytes 4.5e+09
# HELP sglang:token_usage The fraction of the KV/token cache in use
# TYPE sglang:token_usage gauge
sglang:token_usage 0.5
sglang:max_total_num_tokens 100000
sglang:num_running_reqs 3
sglang:num_queue_reqs 1
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="0.5"} 2
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="1.0"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="true",le="+Inf"} 4
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="0.5"} 1
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="1.0"} 3
sglang:time_to_first_token_seconds_bucket{is_streaming="false",le="+Inf"} 3
sglang:time_to_first_token_seconds_sum{is_streaming="true"} 2.4
sglang:time_to_first_token_seconds_sum{is_streaming="false"} 1.8
sglang:time_to_first_token_seconds_count{is_streaming="true"} 4
sglang:time_to_first_token_seconds_count{is_streaming="false"} 3
sglang:e2e_request_latency_seconds_sum{is_streaming="true"} 6.2
sglang:e2e_request_latency_seconds_sum{is_streaming="false"} 3.6
sglang:generation_tokens_total{is_streaming="true"} 500
sglang:generation_tokens_total{is_streaming="false"} 300
sglang:num_requests_total{is_streaming="true"} 4
sglang:num_requests_total{is_streaming="false"} 3
`

// TestNIM_ScrapeMetrics_VLLMProfile pins that a NIM container backed by the
// vLLM profile yields the same BackendMetrics as the vLLM engine itself: the
// scrape hits /v1/metrics and delegates to the vLLM parser. The fixture has
// the real body ordering — the first vllm: sample sits behind python_gc_* and
// go_* series, around line 39.
func TestNIM_ScrapeMetrics_VLLMProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed vLLM profile values")
	}

	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if *got != want {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.42)
	assertF("KVCapacityTokens", m.KVCapacityTokens, 3200)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	assertF("PreemptionsTotal", m.PreemptionsTotal, 7)
	// Average = sum/count = 3.0/10 = 0.3.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.3)

	if m.P90TTFTSeconds == nil {
		t.Fatal("P90TTFTSeconds is nil")
	}
	if p := *m.P90TTFTSeconds; !(p > 0.5 && p <= 1.0) {
		t.Errorf("P90TTFTSeconds = %v, want within (0.5, 1.0]", p)
	}
}

// TestNIM_ScrapeMetrics_SGLangProfile pins that the SGLang profile's metrics
// are parsed too, with the is_streaming variants merged like the SGLang
// engine does, despite the real body ordering (python_gc_* and go_* first).
func TestNIM_ScrapeMetrics_SGLangProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m == nil {
		t.Fatal("ScrapeMetrics = nil metrics, want parsed SGLang profile values")
	}
	assertF := func(name string, got *float64, want float64) {
		if got == nil {
			t.Errorf("%s is nil", name)
		} else if math.Abs(*got-want) > 1e-9 {
			t.Errorf("%s = %v, want %v", name, *got, want)
		}
	}
	assertF("KVCacheUtilization", m.KVCacheUtilization, 0.5)
	assertF("KVCapacityTokens", m.KVCapacityTokens, 100000)
	assertF("RunningRequests", m.RunningRequests, 3)
	assertF("WaitingRequests", m.WaitingRequests, 1)
	// Merged TTFT average = (2.4+1.8)/(4+3) = 0.6.
	assertF("AvgTTFTSeconds", m.AvgTTFTSeconds, 0.6)
	if m.TTFTHistogram == nil || m.TTFTHistogram.Count != 7 || math.Abs(m.TTFTHistogram.Sum-4.2) > 1e-9 {
		t.Errorf("TTFTHistogram = %+v, want sum 4.2 count 7", m.TTFTHistogram)
	}
	// Decode tokens = 800 − 7.
	if m.DecodeTokensTotal == nil || *m.DecodeTokensTotal != 793 {
		t.Errorf("DecodeTokensTotal = %v, want 793", m.DecodeTokensTotal)
	}
	// Decode seconds = e2e (9.8) − TTFT (4.2).
	if m.DecodeSecondsTotal == nil || math.Abs(*m.DecodeSecondsTotal-5.6) > 1e-9 {
		t.Errorf("DecodeSecondsTotal = %v, want 5.6", m.DecodeSecondsTotal)
	}
}

// TestNIM_ScrapeMetrics_MatchesEngineParser pins usage equality: for the same
// metrics body, the NIM scrape's BackendMetrics equals the delegate engine's
// own parse, so NIM's figures are the figures the engine would report.
func TestNIM_ScrapeMetrics_MatchesEngineParser(t *testing.T) {
	t.Run("vllm profile", func(t *testing.T) {
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
		})
		nim, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("NIM ScrapeMetrics: %v", err)
		}
		eng, err := (&agent.VLLMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("vLLM ScrapeMetrics: %v", err)
		}
		if !reflect.DeepEqual(nim, eng) {
			t.Errorf("NIM parse != vLLM parse:\nnim  = %+v\nvllm = %+v", nim, eng)
		}
	})
	t.Run("sglang profile", func(t *testing.T) {
		url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, nimSGLangMetricsFixture) //nolint:errcheck
		})
		nim, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("NIM ScrapeMetrics: %v", err)
		}
		eng, err := (&agent.SGLangEngine{}).ScrapeMetrics(context.Background(), url, cl)
		if err != nil {
			t.Fatalf("SGLang ScrapeMetrics: %v", err)
		}
		if !reflect.DeepEqual(nim, eng) {
			t.Errorf("NIM parse != SGLang parse:\nnim    = %+v\nsglang = %+v", nim, eng)
		}
	})
}

// TestNIM_ScrapeMetrics_SGLangDecodeSecondsHeld pins that SGLang metrics
// scraped before WaitForReady still keep the parser's monotonic floor. The
// figure feeds the router's latency model, so a drop between scrapes —
// SGLang observes a request's TTFT at its first token but its e2e latency
// only when it finishes — would distort routing.
func TestNIM_ScrapeMetrics_SGLangDecodeSecondsHeld(t *testing.T) {
	body := "sglang:generation_tokens_total 1000\n" +
		"sglang:num_requests_total 10\n" +
		"sglang:e2e_request_latency_seconds_sum 20\n" +
		"sglang:time_to_first_token_seconds_sum 1\n"
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/version":
			http.NotFound(w, r)
		case "/v1/metrics":
			io.WriteString(w, body) //nolint:errcheck
		}
	})
	e := &agent.NIMEngine{}
	scrape := func() float64 {
		t.Helper()
		m, err := e.ScrapeMetrics(context.Background(), url, cl)
		if err != nil || m == nil || m.DecodeSecondsTotal == nil {
			t.Fatalf("ScrapeMetrics: m=%v err=%v", m, err)
		}
		return *m.DecodeSecondsTotal
	}

	if got := scrape(); got != 19 {
		t.Fatalf("first scrape = %v, want 19", got)
	}
	// A request reached its first token (TTFT +0.8), none finished: raw
	// 20 − 1.8 = 18.2, held at 19 by the delegate's floor.
	body = "sglang:generation_tokens_total 1000\n" +
		"sglang:num_requests_total 10\n" +
		"sglang:e2e_request_latency_seconds_sum 20\n" +
		"sglang:time_to_first_token_seconds_sum 1.8\n"
	if got := scrape(); got != 19 {
		t.Errorf("after a first token = %v, want 19 (held, not 18.2)", got)
	}
}

// TestNIM_ScrapeMetrics_UnknownProfile pins the no-data fallback: when the
// body carries neither vllm: nor sglang: series, the scrape returns (nil,
// nil) — no borrowed or zero figures.
func TestNIM_ScrapeMetrics_UnknownProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "some_other_engine:requests 1\n") //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics for an unknown profile", m)
	}
}

// TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile keeps comment text from
// making an unknown profile look like engine metrics.
func TestNIM_ScrapeMetrics_CommentDoesNotDetectProfile(t *testing.T) {
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/metrics" {
			io.WriteString(w, "# HELP something vllm:note example\n# TYPE something gauge\nsomething 1\n") //nolint:errcheck
		}
	})

	m, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl)
	if err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}
	if m != nil {
		t.Errorf("ScrapeMetrics = %+v, want nil metrics when vllm: appears only in a comment", m)
	}
}

// TestNIM_ScrapeMetrics_RequestsNIMPath pins the endpoint: NIM serves its
// Prometheus exposition on /v1/metrics (not the engines' /metrics), and one
// scrape performs exactly one GET there and never /metrics.
func TestNIM_ScrapeMetrics_RequestsNIMPath(t *testing.T) {
	var gets []string
	url, cl := vllmBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets = append(gets, r.URL.Path)
		}
		io.WriteString(w, nimVLLMMetricsFixture) //nolint:errcheck
	})

	if _, err := (&agent.NIMEngine{}).ScrapeMetrics(context.Background(), url, cl); err != nil {
		t.Fatalf("ScrapeMetrics: %v", err)
	}

	metricsHits, wrongPath := 0, 0
	for _, p := range gets {
		switch p {
		case "/v1/metrics":
			metricsHits++
		case "/metrics":
			wrongPath++
		}
	}
	if metricsHits != 1 {
		t.Errorf("GET /v1/metrics count = %d, want exactly 1", metricsHits)
	}
	if wrongPath != 0 {
		t.Errorf("GET /metrics count = %d, want 0", wrongPath)
	}
}

// TestNIM_Tokenize_SGLangProfileProxyPath pins that the SGLang profile's
// tokenization reaches the path the NIM proxy serves. The proxy 404s SGLang's
// /v1/tokenize; its /tokenize takes messages and applies the chat template.
// The handler records what it was asked and answers the way the real proxy
// does.
func TestNIM_Tokenize_SGLangProfileProxyPath(t *testing.T) {
	e := &agent.NIMEngine{}
	var posts []string
	var sawV1Tokenize bool
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			return
		}
		if r.URL.Path == "/v1/tokenize" {
			sawV1Tokenize = true
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/tokenize" {
			return
		}
		posts = append(posts, r.URL.Path)
		var req struct {
			Model    string              `json:"model"`
			Messages []map[string]string `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Messages) == 0 {
			http.Error(w, `{"error":"messages required"}`, http.StatusBadRequest)
			return
		}
		// Chat template applied: one message renders two tokens, and each
		// further message adds three (the message's own tokens plus the
		// opening token the probe looks for).
		switch len(req.Messages) {
		case 1:
			io.WriteString(w, `{"tokens":[5,6]}`) //nolint:errcheck
		default:
			io.WriteString(w, `{"tokens":[5,6,5,7,5,8]}`) //nolint:errcheck
		}
	})

	// The profile resolves through the same backend (no /version), then the
	// tokenization POSTs land on /tokenize.
	toks, err := e.TokenizeChat(context.Background(), url, cl, "m", []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("TokenizeChat: %v", err)
	}
	if len(toks) != 2 || toks[0] != 5 || toks[1] != 6 {
		t.Errorf("TokenizeChat = %v, want [5 6]", toks)
	}
	start, err := e.MessageStartToken(context.Background(), url, cl, "m")
	if err != nil {
		t.Fatalf("MessageStartToken: %v", err)
	}
	if start != 5 {
		t.Errorf("MessageStartToken = %d, want 5", start)
	}
	if sawV1Tokenize {
		t.Error("a tokenize request reached /v1/tokenize, which the NIM proxy 404s")
	}
	// TokenizeChat posts once; MessageStartToken renders one and three
	// messages, so it posts twice.
	if len(posts) != 3 {
		t.Errorf("POST /tokenize count = %d, want 3 (TokenizeChat plus two MessageStart probes)", len(posts))
	}
}

// TestNIM_ForwardChat delegates to the backend and surfaces its BackendError.
func TestNIM_ForwardChat(t *testing.T) {
	e := &agent.NIMEngine{}
	req := domain.ChatRequest{Model: "m", RawBytes: []byte(`{"model":"m","messages":[]}`)}
	url, cl := nimVLLMBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			w.Header().Set("X-Backend", "nim")
			io.WriteString(w, `{"id":"c1","object":"chat.completion"}`) //nolint:errcheck
		}
	})
	body, hdr, err := e.ForwardChat(context.Background(), url, cl, "m", req)
	if err != nil {
		t.Fatalf("ForwardChat: %v", err)
	}
	if hdr.Get("X-Backend") != "nim" || string(body) != `{"id":"c1","object":"chat.completion"}` {
		t.Errorf("ForwardChat response = body %q, header %q", body, hdr.Get("X-Backend"))
	}

	url, cl = nimVLLMBackend(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":"bad request"}`) //nolint:errcheck
	})
	_, _, err = e.ForwardChat(context.Background(), url, cl, "m", req)
	var be *agent.BackendError
	if !errors.As(err, &be) {
		t.Fatalf("expected *agent.BackendError, got %T (%v)", err, err)
	}
	if be.HTTPStatus != http.StatusBadRequest {
		t.Errorf("BackendError status = %d, want 400", be.HTTPStatus)
	}
}

// TestNIM_Warm_SGLangProfile pins that the SGLang profile's warm-up (a
// one-token chat completion) runs through the NIM engine.
func TestNIM_Warm_SGLangProfile(t *testing.T) {
	e := &agent.NIMEngine{}
	url, cl := nimSGLangBackend(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			fmt.Fprint(w, `{"id":"c1"}`)
		}
	})
	w, ok := any(e).(agent.Warmer)
	if !ok {
		t.Fatal("NIMEngine does not implement Warmer")
	}
	if err := w.Warm(context.Background(), url, cl, "m"); err != nil {
		t.Errorf("Warm: %v", err)
	}
}
