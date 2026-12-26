//go:build windows

package jdbcbridge

import "os/exec"

func detachProcess(_ *exec.Cmd) {}
