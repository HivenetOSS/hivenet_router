// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package metrics_test

import (
	"errors"
	"sync"
	"testing"

	"hivenet_router/internal/domain"
	"hivenet_router/internal/metrics"
	"hivenet_router/test/testutil"

	"github.com/libp2p/go-libp2p/core/peer"
)

// historyStorage keeps an agent's lifetime history, and can make reads fail
// like the on-disk store while its helper process is restarting.
type historyStorage struct {
	testutil.NoopStorage
	mu        sync.Mutex
	hist      *domain.AgentUniversalHistory
	failReads bool
	writes    int
}

func (s *historyStorage) GetUniversalHistory(peer.ID) (*domain.AgentUniversalHistory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failReads {
		return nil, errors.New("storage unavailable")
	}
	if s.hist == nil {
		return nil, nil
	}
	h := *s.hist
	return &h, nil
}

func (s *historyStorage) SetUniversalHistory(_ peer.ID, h *domain.AgentUniversalHistory) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := *h
	s.hist = &c
	s.writes++
	return nil
}

func (s *historyStorage) setFailReads(v bool) {
	s.mu.Lock()
	s.failReads = v
	s.mu.Unlock()
}

// An agent that registers while the stored history cannot be read must not
// have its lifetime counters and SRTT overwritten by this session's alone at
// the next flush; once the history can be read, it is adopted and the
// session's counters are added to it.
func TestUniversalCounterStore_UnreadHistoryIsNotOverwritten(t *testing.T) {
	stor := &historyStorage{hist: &domain.AgentUniversalHistory{
		SuccessfulRequests: 100, FailedRequests: 5, InputTokens: 1000, OutputTokens: 2000, SRTT: 12, RTTVAR: 3,
	}}
	store := metrics.NewUniversalCounterStore(stor, metrics.NewRouterMetrics())

	id := peer.ID("agent-history-0001")
	stor.setFailReads(true) // the helper is restarting when the agent registers
	store.Bootstrap(id, "m", "vllm", "org", "machine")
	agent := domain.NewAgent(id, domain.AgentMetadata{Model: "m", Engine: "vllm", Capacity: 10}, "")
	store.RecordSuccess(agent, 10, 20, 15)
	store.RecordSuccess(agent, 10, 20, 15)
	store.RecordSuccess(agent, 10, 20, 15)

	store.FlushAll()
	if stor.writes != 0 {
		t.Fatalf("FlushAll wrote %d time(s) while the stored history was unreadable; it would overwrite the lifetime counters", stor.writes)
	}
	if stor.hist.SuccessfulRequests != 100 {
		t.Fatalf("stored history changed to %+v", stor.hist)
	}

	stor.setFailReads(false)
	store.FlushAll()
	got := stor.hist
	if stor.writes != 1 {
		t.Fatalf("FlushAll wrote %d time(s) after the store recovered, want 1", stor.writes)
	}
	if got.SuccessfulRequests != 103 || got.FailedRequests != 5 || got.InputTokens != 1030 || got.OutputTokens != 2060 {
		t.Fatalf("history after recovery = %+v, want the stored totals plus this session's 3 requests", got)
	}
	if got.SRTT <= 0 {
		t.Fatalf("SRTT = %v: the stored SRTT was lost", got.SRTT)
	}

	// A later flush keeps adding only this session's new counters.
	store.RecordSuccess(agent, 1, 1, 15)
	store.FlushAll()
	if stor.hist.SuccessfulRequests != 104 {
		t.Fatalf("successful requests = %d after one more request, want 104", stor.hist.SuccessfulRequests)
	}
}

// FlushAll adopts the stored history (and so rewrites the baselines) while the
// hot path and the stats readers use them without taking its lock. Run with
// -race: the baselines must be safe to read during the adoption.
func TestUniversalCounterStore_HistoryAdoptionIsRaceFree(t *testing.T) {
	stor := &historyStorage{hist: &domain.AgentUniversalHistory{SuccessfulRequests: 100, FailedRequests: 5, SRTT: 12, RTTVAR: 3}}
	store := metrics.NewUniversalCounterStore(stor, metrics.NewRouterMetrics())
	id := peer.ID("agent-history-0002")
	agent := domain.NewAgent(id, domain.AgentMetadata{Model: "m", Engine: "vllm", Capacity: 10}, "")

	for i := 0; i < 50; i++ {
		stor.setFailReads(true)
		store.Bootstrap(id, "m", "vllm", "org", "machine") // history unread again
		stor.setFailReads(false)

		var wg sync.WaitGroup
		wg.Add(3)
		go func() { defer wg.Done(); store.FlushAll() }() // adopts the history
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				store.RecordSuccess(agent, 1, 1, 10)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				store.GetAgentStats(id)
				store.LiveSnapshot(id)
			}
		}()
		wg.Wait()
	}
}
