//go:build !unix

package agents

import "os"

func openContentFile(path string) (*os.File, error) { return os.Open(path) }
