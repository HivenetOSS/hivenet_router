// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright 2026 Hive Computing Services SA

//go:build !windows

package diskkv

import (
	"os/exec"
	"syscall"
)

// isolate puts the helper in its own process group so a terminal ^C or a
// signal sent to the router's group does not kill it before the router has
// closed it cleanly. The helper exits on its own when the router closes the
// request pipe.
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}
