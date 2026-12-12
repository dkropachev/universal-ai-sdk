//go:build unix

package agents

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"
)

func TestContentRejectsFIFOWithoutBlocking(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := snapshotContent(context.Background(), "", []ContentBlock{{Type: ContentResource, Resource: &ResourceContent{URI: "urn:fifo", MediaType: "text/plain", Path: path}}}); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
}
