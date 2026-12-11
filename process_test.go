//go:build linux

package agents

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestCloseTerminatesDescendantsAfterParentExit(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	script := filepath.Join(t.TempDir(), "parent.sh")
	// The child ignores TERM and inherits stdout. Killing only the parent would
	// leave both the descendant and the protocol reader alive indefinitely.
	body := fmt.Sprintf("#!/bin/sh\ntrap 'exit 0' TERM\nsh -c 'trap \"\" TERM; echo $$ > %s; while :; do sleep 20; done' &\nwait\n", pidFile)
	if err := os.WriteFile(script, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	deadline := time.Now().Add(time.Second)
	var pid int
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(pidFile)
		pid, _ = strconv.Atoi(strings.TrimSpace(string(data)))
		if pid > 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("descendant never started")
	}
	start := time.Now()
	conn.close()
	if time.Since(start) > 2*time.Second {
		t.Fatal("close exceeded process grace")
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err == nil {
		parts := strings.Fields(string(data))
		if len(parts) > 2 && parts[2] != "Z" && parts[2] != "X" {
			t.Fatal("descendant survived close", parts[2])
		}
	}
	select {
	case <-conn.done:
	case <-time.After(time.Second):
		t.Fatal("descendant retained protocol pipe")
	}
}

func TestMessageCancellationUnblocksBlockedProtocolWrite(t *testing.T) {
	script := filepath.Join(t.TempDir(), "unresponsive.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ntrap '' TERM\nwhile :; do sleep 20; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	stop := context.AfterFunc(ctx, conn.close)
	defer stop()
	done := make(chan error, 1)
	go func() {
		done <- conn.call(ctx, "too-large-to-fit-in-pipe", map[string]any{"data": strings.Repeat("x", 1<<20)}, nil)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("unresponsive peer succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled write never unblocked")
	}
}

func TestSetupLockCancellation(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "runtime")
	unlock, err := setupLock(context.Background(), directory)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := setupLock(ctx, directory); err != context.DeadlineExceeded {
		t.Fatal(err)
	}
}

func TestMalformedNativeFramesFailWithoutExposingPayload(t *testing.T) {
	for i, frame := range []string{`{}`, `{"id":true,"result":{}}`, `{"id":1,"result":{},"error":{"code":-1,"message":"secret-credential"}}`, `not-json secret-credential`} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			script := filepath.Join(t.TempDir(), "invalid.sh")
			body := "#!/bin/sh\nprintf '%s\\n' '" + frame + "'\nsleep 30\n"
			if err := os.WriteFile(script, []byte(body), 0700); err != nil {
				t.Fatal(err)
			}
			conn, err := openConnection(script, nil, os.Environ(), "", true, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.close()
			select {
			case <-conn.done:
				if strings.Contains(conn.failure().Error(), "secret-credential") {
					t.Fatal("leaked malformed payload")
				}
			case <-time.After(time.Second):
				t.Fatal("malformed native frame did not fail connection")
			}
		})
	}
}
