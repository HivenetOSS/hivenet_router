// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

//go:build windows

package diskkv

import "os/exec"

func isolate(cmd *exec.Cmd) {}
