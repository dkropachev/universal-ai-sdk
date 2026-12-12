//go:build unix

package agents

import (
	"os"
	"syscall"
)

func openContentFile(path string) (*os.File, error) {
	// A FIFO/device substituted for a regular file must not block admission.
	return os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
}
