// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package shared_test

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"hivenet_router/internal/auth"
)

// The serverless per-(key, model) request bucket a model's certified limits
// set is one site-wide bucket, like every request bucket: two routers
// splitting a key's traffic admit what one router would.
func TestServerlessRPMSharedAcrossRouters(t *testing.T) {
	mr := miniredis.RunT(t)
	rs := newFleet(t, mr, 2)
	const rpm = 60 // burst = a full minute
	bucket := auth.ServerlessRPMModel("m")
	allowed := 0
	for i := 0; i < 300; i++ {
		if ok, _, _ := rs[i%2].rate.AllowRequest("t", "key", bucket, rpm); ok {
			allowed++
		}
		if i%30 == 0 {
			time.Sleep(interval + interval/2)
		}
	}
	if allowed > rpm+10 {
		t.Fatalf("admitted %d against a shared limit of %d", allowed, rpm)
	}
	if allowed < rpm*3/4 {
		t.Fatalf("admitted only %d: the shared limit is far too strict", allowed)
	}
	// The per-model quota shape's bucket for the same key and model is
	// another bucket: still full.
	if ok, _, _ := rs[0].rate.AllowRequest("t", "key", "m", rpm); !ok {
		t.Fatal("the per-model quota bucket was charged by the serverless one")
	}
}
