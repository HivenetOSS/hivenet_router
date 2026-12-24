// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"context"
	"net/http"

	"github.com/libp2p/go-libp2p/core/peer"
)

// from returns req as if it had arrived over libp2p from the peer id: the
// handlers accept a session token only from the peer that registered with it.
func from(id peer.ID, req *http.Request) *http.Request {
	return req.WithContext(context.WithValue(req.Context(), callerKey{}, id))
}
