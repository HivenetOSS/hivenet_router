// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

package router

import (
	"time"

	"hivenet_router/internal/config"
	"hivenet_router/internal/diskkv"
)

// openDiskStore opens one of the router's on-disk BadgerDB instances the way
// cfg.StorageIsolation says: in a helper child process (the default, so a
// frozen or hung volume cannot stall the router) or inside this process.
// callTimeout bounds each call to the helper.
func openDiskStore(cfg *config.Config, name, path string, syncWrites bool, callTimeout time.Duration) (diskkv.Store, error) {
	if cfg.StorageIsolation != "process" {
		return diskkv.OpenLocal(diskkv.LocalOptions{Path: path, SyncWrites: syncWrites})
	}
	return diskkv.OpenRemote(diskkv.RemoteConfig{
		Name:        name,
		Path:        path,
		SyncWrites:  syncWrites,
		CallTimeout: callTimeout,
		Logf:        log.Warnf,
	})
}
