package agents

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// These fixtures are rejected before any version/auth/native process starts.
// Public Start and Login must retain the SDK recovery guidance without retaining
// filesystem paths, binary contents or arbitrary receipt fields as causes.
func TestPublicRuntimeInstallationPreflightDiagnostics(t *testing.T) {
	for _, scenario := range []string{"missing-receipt", "malformed-receipt", "mismatched-receipt", "missing-binary", "corrupt-binary", "binary-receipt-mismatch", "missing-companion", "corrupt-companion", "missing-companion-receipt", "mismatched-companion-receipt"} {
		for _, operation := range []string{"start", "login"} {
			t.Run(scenario+"/"+operation, func(t *testing.T) {
				r := fixtureRuntime(t, Codex)
				cleanupFixtureAgent(t, r, "a") // registered before any unexpected Start success
				b := bindings()[Codex]
				providerDir := filepath.Join(r.Directory, "providers", string(Codex), b.Version)
				binary := filepath.Join(providerDir, b.Executable)
				receiptPath := filepath.Join(providerDir, "receipt.json")
				data, err := os.ReadFile(receiptPath)
				if err != nil {
					t.Fatal(err)
				}
				var receipt installReceipt
				if err := json.Unmarshal(data, &receipt); err != nil {
					t.Fatal(err)
				}
				companion := "codex-code-mode-host"
				companionPath := filepath.Join(providerDir, companion)
				writeReceipt := func() {
					t.Helper()
					data, err := json.Marshal(receipt)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(receiptPath, data, 0600); err != nil {
						t.Fatal(err)
					}
				}
				writeCorrupt := func(path string) {
					t.Helper()
					if err := os.Chmod(path, 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, []byte("secret-credential binary content"), 0500); err != nil {
						t.Fatal(err)
					}
				}
				switch scenario {
				case "missing-receipt":
					err = os.Remove(receiptPath)
				case "malformed-receipt":
					err = os.WriteFile(receiptPath, []byte(`{"secret-credential":`), 0600)
				case "mismatched-receipt":
					receipt.Version = "secret-credential"
					receipt.ArtifactDigest = "secret-credential"
					writeReceipt()
				case "missing-binary":
					err = os.Remove(binary)
				case "corrupt-binary":
					writeCorrupt(binary)
				case "binary-receipt-mismatch":
					receipt.BinaryDigest = "secret-credential"
					writeReceipt()
				case "missing-companion":
					err = os.Remove(companionPath)
				case "corrupt-companion":
					writeCorrupt(companionPath)
				case "missing-companion-receipt":
					delete(receipt.Companions, companion)
					writeReceipt()
				case "mismatched-companion-receipt":
					value := receipt.Companions[companion]
					value.ArtifactDigest = "secret-credential"
					receipt.Companions[companion] = value
					writeReceipt()
				}
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if operation == "start" {
					err = r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}})
				} else {
					err = r.Login(ctx, Codex, LoginOptions{Mode: LoginHeadless, Stdout: io.Discard, Stderr: io.Discard})
				}
				if !errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "InstallRuntime explicitly") {
					t.Fatalf("missing unavailable/recovery: %v", err)
				}
				if strings.Contains(scenario, "companion") && !strings.Contains(err.Error(), "companion") {
					t.Fatalf("lost companion guidance: %v", err)
				}
				var typed *Error
				if !errors.As(err, &typed) || typed.Provider != Codex || typed.Operation != operation {
					t.Fatalf("missing operation context: %v", err)
				}
				assertSafeErrorTree(t, err)
				assertErrorTreeExcludes(t, err, r.Directory)
			})
		}
	}
}
func assertErrorTreeExcludes(t *testing.T, err error, private string) {
	t.Helper()
	if err == nil {
		return
	}
	if strings.Contains(err.Error(), private) {
		t.Fatalf("private setup path exposed: %v", err)
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range many.Unwrap() {
			assertErrorTreeExcludes(t, cause, private)
		}
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		assertErrorTreeExcludes(t, one.Unwrap(), private)
	}
}

func TestPublicRuntimeSetupInputDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name     string
		request  Request
		kind     ErrorKind
		reason   string
		sentinel error
	}{
		{"logical ID", Request{Agent: AgentConfig{Provider: Codex}}, ErrUnsupportedFeature, "logical AgentID is required", nil},
		{"invalid output schema", Request{AgentID: "a", Agent: AgentConfig{Provider: Codex, OutputSchema: map[string]any{"type": "secret-credential"}}}, ErrUnsupportedFeature, "invalid output schema", ErrInvalidOutputSchema},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &SDKRuntime{}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err := r.Start(ctx, tc.request)
			if !errors.Is(err, tc.kind) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("input diagnostic: %v", err)
			}
			if tc.sentinel != nil && !errors.Is(err, tc.sentinel) {
				t.Fatal("lost existing sentinel", err)
			}
			assertSafeErrorTree(t, err)
		})
	}
	for _, operation := range []string{"start", "login"} {
		t.Run("private state conflict/"+operation, func(t *testing.T) {
			r := fixtureRuntime(t, Codex, "CODEX_HOME=secret-credential")
			cleanupFixtureAgent(t, r, "a")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var err error
			if operation == "start" {
				err = r.Start(ctx, Request{AgentID: "a", Agent: AgentConfig{Provider: Codex}})
			} else {
				err = r.Login(ctx, Codex, LoginOptions{Mode: LoginHeadless, Stdout: io.Discard, Stderr: io.Discard})
			}
			if !errors.Is(err, ErrOwnershipConflict) || !strings.Contains(err.Error(), "CODEX_HOME conflicts") || !strings.Contains(err.Error(), "SDKRuntime.Directory") {
				t.Fatal(err)
			}
			assertSafeErrorTree(t, err)
			assertErrorTreeExcludes(t, err, r.Directory)
		})
	}
}
