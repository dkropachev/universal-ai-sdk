//go:build unix

package agents

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestContentRejectsFIFOWithoutBlocking(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "fifo")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	// If nonblocking open regresses, release its blocked reader on assertion
	// failure so the test goroutine and file descriptor still get cleaned up.
	t.Cleanup(func() {
		file, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0)
		if err == nil {
			_ = file.Close()
		}
	})
	if _, err := contentTestCall(t, ctx, func() ([]ContentBlock, error) {
		return snapshotContent(ctx, "", []ContentBlock{{Type: ContentResource, Resource: &ResourceContent{URI: "urn:fifo", MediaType: "text/plain", Path: path}}})
	}); !errors.Is(err, ErrInvalidContent) {
		t.Fatal(err)
	}
}
