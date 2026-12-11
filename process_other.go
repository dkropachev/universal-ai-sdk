//go:build !unix

package agents

import "os/exec"

func configureProcess(command *exec.Cmd) {}
func killProcess(command *exec.Cmd) {
	if command.Process != nil {
		_ = command.Process.Kill()
	}
}

func terminateProcess(command *exec.Cmd) { killProcess(command) }
