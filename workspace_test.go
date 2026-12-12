package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type workspaceBackend struct {
	capability       WorkspaceCapability
	create           func(context.Context, NativeWorkspaceRequest) (NativeWorkspaceReceipt, error)
	inspect          func(context.Context, NativeWorkspaceReceipt) (bool, error)
	remove           func(context.Context, NativeWorkspaceReceipt) error
	creates, removes atomic.Int32
}

func (b *workspaceBackend) Run(ctx context.Context, r Request, emit func(Event)) (Response, error) {
	return Response{Text: r.Agent.Directory}, ctx.Err()
}
func (b *workspaceBackend) WorkspaceCapability(p Provider) (WorkspaceCapability, error) {
	return b.capability, nil
}
func (b *workspaceBackend) CreateWorkspace(ctx context.Context, r NativeWorkspaceRequest) (NativeWorkspaceReceipt, error) {
	b.creates.Add(1)
	if b.create != nil {
		return b.create(ctx, r)
	}
	err := os.Mkdir(r.Directory, 0700)
	return NativeWorkspaceReceipt{ID: r.ID, Directory: r.Directory}, err
}
func (b *workspaceBackend) InspectWorkspace(ctx context.Context, r NativeWorkspaceReceipt) (bool, error) {
	if b.inspect != nil {
		return b.inspect(ctx, r)
	}
	return false, ctx.Err()
}
func (b *workspaceBackend) RemoveWorkspace(ctx context.Context, r NativeWorkspaceReceipt) error {
	b.removes.Add(1)
	if b.remove != nil {
		return b.remove(ctx, r)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Remove(r.Directory)
}
func nativeWorkspaceBackend() *workspaceBackend {
	return &workspaceBackend{capability: WorkspaceCapability{Provider: Claude, Version: "fixture-1", Capability: Capability{Feature: FeatureWorkspaceIsolation, Support: SupportSupported, Availability: AvailabilityAvailable, Evidence: "deterministic ownership/create/inspect/remove fixture"}}}
}

// Positive fixtures use physical paths even when the host TMPDIR is a symlink.
// Tests that exercise symlink rejection construct their links explicitly.
func workspaceTempDir(t *testing.T) string {
	t.Helper()
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func prepareTestWorkspace(t *testing.T, b *workspaceBackend, cleanup WorkspaceCleanup) *Workspace {
	t.Helper()
	w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: Claude, Root: workspaceTempDir(t), Cleanup: cleanup})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestCallerWorkspaceBindingNeverOwnsOrDeletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	directory := workspaceTempDir(t)
	file := filepath.Join(directory, "caller.txt")
	if err := os.WriteFile(file, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	b := nativeWorkspaceBackend()
	w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: CallerWorkspace, Directory: directory, Cleanup: RemoveCleanWorkspace})
	if err != nil {
		t.Fatal(err)
	}
	config, err := w.Bind(AgentConfig{Provider: Codex})
	if err != nil {
		t.Fatal(err)
	}
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"worker": config}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	result, err := o.Run(ctx, "worker", "work")
	if err != nil || result.Text != directory {
		t.Fatalf("binding: %+v %v", result, err)
	}
	if err = w.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(file); err != nil {
		t.Fatal(err)
	}
	if s := w.Snapshot(); s.SDKCreated || s.NativeOwned || s.State != "preserved" || b.creates.Load() != 0 || b.removes.Load() != 0 {
		t.Fatalf("ownership: %+v", s)
	}
	if _, err = w.Bind(config); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("binding after cleanup: %v", err)
	}
}

func TestNativeWorkspaceCapabilitiesGateCreation(t *testing.T) {
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		s, err := ReviewedCapabilities(p)
		if err != nil || s.Lookup(FeatureWorkspaceIsolation).Support != SupportUnsupported {
			t.Fatalf("reviewed %s: %+v %v", p, s, err)
		}
		w, err := PrepareWorkspace(context.Background(), &SDKRuntime{}, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: p, Root: workspaceTempDir(t)})
		if w != nil || !errors.Is(err, ErrUnsupportedFeature) {
			t.Fatalf("unsupported %s: %v %v", p, w, err)
		}
	}
	for _, tc := range []struct {
		name   string
		mutate func(*workspaceBackend)
		want   error
	}{
		{"unknown support", func(b *workspaceBackend) { b.capability.Capability.Support = SupportUnknown }, ErrUnavailable},
		{"unknown availability", func(b *workspaceBackend) { b.capability.Capability.Availability = AvailabilityUnknown }, ErrUnavailable},
		{"unavailable", func(b *workspaceBackend) { b.capability.Capability.Availability = AvailabilityUnavailable }, ErrUnavailable},
		{"no evidence", func(b *workspaceBackend) { b.capability.Capability.Evidence = "" }, ErrUnsupportedFeature},
		{"wrong provider", func(b *workspaceBackend) { b.capability.Provider = Codex }, ErrUnsupportedFeature},
		{"no version", func(b *workspaceBackend) { b.capability.Version = "" }, ErrUnsupportedFeature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			tc.mutate(b)
			root := workspaceTempDir(t)
			w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: Claude, Root: root})
			entries, _ := os.ReadDir(root)
			if w != nil || !errors.Is(err, tc.want) || b.creates.Load() != 0 || len(entries) != 0 {
				t.Fatalf("gate: %v %v calls %d entries %d", w, err, b.creates.Load(), len(entries))
			}
		})
	}
}

func TestNativeWorkspaceCleanModifiedAndPreservePolicies(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   WorkspaceCleanup
		modified bool
		state    string
		removed  int32
	}{
		{"clean", RemoveCleanWorkspace, false, "removed", 1}, {"modified", RemoveCleanWorkspace, true, "preserved_modified", 0}, {"explicit preserve", PreserveWorkspace, false, "preserved", 0}, {"default preserve", "", false, "preserved", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			w := prepareTestWorkspace(t, b, tc.policy)
			s := w.Snapshot()
			if !s.SDKCreated || !s.NativeOwned {
				t.Fatalf("creation: %+v", s)
			}
			b.inspect = func(context.Context, NativeWorkspaceReceipt) (bool, error) { _ = w.Snapshot(); return tc.modified, nil }
			if err := w.Cleanup(context.Background()); err != nil {
				t.Fatal(err)
			}
			if s = w.Snapshot(); s.State != tc.state || b.removes.Load() != tc.removed {
				t.Fatalf("cleanup: %+v calls %d", s, b.removes.Load())
			}
			_, err := os.Stat(s.Directory)
			if tc.removed == 1 && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("removed directory remains: %v", err)
			}
			if tc.removed == 0 && err != nil {
				t.Fatal(err)
			}
			if tc.modified {
				if s.Modified == nil || !*s.Modified {
					t.Fatal("missing modified observation")
				}
				*s.Modified = false
				latest := w.Snapshot()
				if latest.Modified == nil || !*latest.Modified {
					t.Fatal("snapshot shares modified pointer")
				}
			}
		})
	}
}

func TestNativeWorkspaceFailureAndCancellationRetainOwnership(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(map[bool]string{true: "canceled", false: "failed"}[cancel], func(t *testing.T) {
			b := nativeWorkspaceBackend()
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			failure := errors.New("creation failed")
			b.create = func(ctx context.Context, r NativeWorkspaceRequest) (NativeWorkspaceReceipt, error) {
				if err := os.Mkdir(r.Directory, 0700); err != nil {
					return NativeWorkspaceReceipt{}, err
				}
				if cancel {
					stop()
					return NativeWorkspaceReceipt{ID: r.ID, Directory: r.Directory}, nil
				}
				return NativeWorkspaceReceipt{ID: r.ID, Directory: r.Directory}, failure
			}
			w, err := PrepareWorkspace(ctx, b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: Claude, Root: workspaceTempDir(t), Cleanup: RemoveCleanWorkspace})
			want := error(failure)
			if cancel {
				want = context.Canceled
			}
			if !errors.Is(err, want) || w == nil {
				t.Fatalf("partial: %v %v", w, err)
			}
			s := w.Snapshot()
			if s.State != "creation_failed" || !s.NativeOwned || s.Err == nil {
				t.Fatalf("snapshot: %+v", s)
			}
			if _, err = os.Stat(s.Directory); err != nil {
				t.Fatal(err)
			}
			if err = w.Cleanup(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNativeWorkspaceUncertainReceiptAndEscapesPreserved(t *testing.T) {
	for _, tc := range []string{"wrong-token", "escape", "no-receipt", "symlink"} {
		t.Run(tc, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			outside := workspaceTempDir(t)
			if err := os.WriteFile(filepath.Join(outside, "keep"), []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			b.create = func(ctx context.Context, r NativeWorkspaceRequest) (NativeWorkspaceReceipt, error) {
				receipt := NativeWorkspaceReceipt{ID: r.ID, Directory: r.Directory}
				if tc == "symlink" {
					if err := os.Symlink(outside, r.Directory); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := os.Mkdir(r.Directory, 0700); err != nil {
						t.Fatal(err)
					}
				}
				switch tc {
				case "wrong-token":
					receipt.ID = "someone-else"
				case "escape":
					receipt.Directory = outside
				case "no-receipt":
					return NativeWorkspaceReceipt{}, errors.New("uncertain create")
				}
				return receipt, nil
			}
			w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: Claude, Root: workspaceTempDir(t), Cleanup: RemoveCleanWorkspace})
			if err == nil || w == nil {
				t.Fatalf("invalid receipt accepted: %v %v", w, err)
			}
			if err = w.Cleanup(context.Background()); err == nil {
				t.Fatal("removed unowned leftovers")
			}
			if b.removes.Load() != 0 {
				t.Fatal("native removal authorized without verified ownership")
			}
			if _, err = os.Stat(filepath.Join(outside, "keep")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWorkspacePathValidationAndReplacement(t *testing.T) {
	real := workspaceTempDir(t)
	link := filepath.Join(workspaceTempDir(t), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", "relative", link, link + string(os.PathSeparator) + "..", real + string(os.PathSeparator) + "missing" + string(os.PathSeparator) + ".."} {
		if _, err := PrepareWorkspace(context.Background(), nil, WorkspaceOptions{Mode: CallerWorkspace, Directory: path}); err == nil {
			t.Fatalf("accepted invalid directory %q", path)
		}
	}
	// A plain existing child followed by ".." still names its caller-selected
	// parent. Rejection of symlinks must not retarget ordinary path traversal.
	child := filepath.Join(real, "child")
	if err := os.Mkdir(child, 0700); err != nil {
		t.Fatal(err)
	}
	w, err := PrepareWorkspace(context.Background(), nil, WorkspaceOptions{Mode: CallerWorkspace, Directory: child + string(os.PathSeparator) + ".."})
	if err != nil || w.Snapshot().Directory != real {
		t.Fatalf("plain parent traversal: %v %v", w, err)
	}
	for _, swap := range []string{"directory", "container", "root", "source"} {
		t.Run(swap, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
			s := w.Snapshot()
			path := s.Directory
			if swap == "container" {
				path = s.Container
			}
			if swap == "root" {
				path = w.root
			}
			if swap == "source" {
				path = w.Snapshot().SourceDirectory
			}
			original := path + "-original"
			if err := os.Rename(path, original); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(original, path); err != nil {
				t.Fatal(err)
			}
			if err := w.Cleanup(context.Background()); !errors.Is(err, ErrOwnershipConflict) {
				t.Fatalf("swap cleanup: %v", err)
			}
			if b.removes.Load() != 0 {
				t.Fatal("removed replaced path")
			}
		})
	}
}

func TestWorkspaceUnknownInspectionAndCleanupFailure(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	failure := errors.New("inspection unavailable")
	b.inspect = func(context.Context, NativeWorkspaceReceipt) (bool, error) { return false, failure }
	if err := w.Cleanup(context.Background()); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if s := w.Snapshot(); s.Modified != nil || s.Err == nil || s.State != "cleanup_failed" || b.removes.Load() != 0 {
		t.Fatalf("unknown state: %+v", s)
	}
	b.inspect = nil
	b.remove = func(context.Context, NativeWorkspaceReceipt) error { return ErrOwnershipConflict }
	if err := w.Cleanup(context.Background()); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.Snapshot().Directory); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Cleanup(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestWorkspaceCleanupIsSerializedAndIdempotent(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := make(chan struct{})
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	b.inspect = func(ctx context.Context, _ NativeWorkspaceReceipt) (bool, error) {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return false, ctx.Err()
		}
		select {
		case <-release:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	results := make(chan error, 8)
	for i := 0; i < cap(results); i++ {
		go func() {
			<-start
			results <- w.Cleanup(ctx)
		}()
	}
	close(start)
	select {
	case <-entered:
	case <-ctx.Done():
		cancel()
	}
	close(release)
	// Always join every bounded operation before reporting failures. Workers
	// never use testing.T, including when cancellation releases a blocked call.
	for i := 0; i < cap(results); i++ {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	if b.removes.Load() != 1 {
		t.Fatalf("removal repeated %d times", b.removes.Load())
	}
}

func TestWorkspaceBindConflictAndCopy(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, PreserveWorkspace)
	if _, err := w.Bind(AgentConfig{Provider: Codex}); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	if _, err := w.Bind(AgentConfig{Provider: Claude, Directory: workspaceTempDir(t)}); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	original := AgentConfig{Provider: Claude, Native: map[string]any{"effort": "low"}}
	bound, err := w.Bind(original)
	if err != nil {
		t.Fatal(err)
	}
	bound.Native["effort"] = "high"
	if original.Directory != "" || original.Native["effort"] != "low" {
		t.Fatal("binding mutates caller configuration")
	}
}

func TestWorkspaceCleanupRetainsExtraContainerFilesAndDoesNotReplay(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	extra := filepath.Join(w.Snapshot().Container, "unexpected")
	if err := os.WriteFile(extra, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := w.Cleanup(context.Background()); err == nil {
		t.Fatal("deleted nonempty container")
	}
	if b.removes.Load() != 1 {
		t.Fatal("missing native removal")
	}
	if _, err := os.Stat(extra); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(extra); err != nil {
		t.Fatal(err)
	}
	if err := w.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.removes.Load() != 1 || w.Snapshot().State != "removed" {
		t.Fatal("replayed native removal")
	}
}

func TestWorkspaceEmptyFailedCreationCanCleanOnlySDKContainer(t *testing.T) {
	b := nativeWorkspaceBackend()
	b.create = func(context.Context, NativeWorkspaceRequest) (NativeWorkspaceReceipt, error) {
		return NativeWorkspaceReceipt{}, errors.New("failed before creation")
	}
	w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: workspaceTempDir(t), Provider: Claude, Root: workspaceTempDir(t), Cleanup: RemoveCleanWorkspace})
	if err == nil || w == nil {
		t.Fatalf("missing partial handle: %v %v", w, err)
	}
	if err = w.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.removes.Load() != 0 || w.Snapshot().NativeOwned {
		t.Fatal("native ownership fabricated")
	}
}

func TestWorkspaceRemovalRevalidatesModificationRace(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	file := filepath.Join(w.Snapshot().Directory, "changed-after-inspect")
	b.inspect = func(context.Context, NativeWorkspaceReceipt) (bool, error) {
		return false, os.WriteFile(file, []byte("work"), 0600)
	}
	b.remove = func(ctx context.Context, r NativeWorkspaceReceipt) error {
		entries, err := os.ReadDir(r.Directory)
		if err != nil {
			return err
		}
		if len(entries) > 0 {
			return ErrOwnershipConflict
		}
		return os.Remove(r.Directory)
	}
	if err := w.Cleanup(context.Background()); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); err != nil {
		t.Fatal(err)
	}
}

func TestWorkspaceReviewedContractMatchesProviderPins(t *testing.T) {
	data, err := os.ReadFile("contracts/workspace-isolation.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		SharedAdapters map[Provider]struct {
			Version string
			Support Support
		} `json:"sharedAdapters"`
	}
	if err = json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	for _, p := range []Provider{Codex, Claude, Antigravity} {
		reviewed, err := ReviewedCapabilities(p)
		if err != nil {
			t.Fatal(err)
		}
		c, ok := contract.SharedAdapters[p]
		if !ok || c.Version != reviewed.Version || c.Support != reviewed.Lookup(FeatureWorkspaceIsolation).Support {
			t.Fatalf("provider contract drift: %s %+v %+v", p, c, reviewed)
		}
	}
}

func workspaceGit(t *testing.T, ctx context.Context, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestNativeWorkspaceGitFixturePreservesIgnoredChangesAndCommits(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required for worktree fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	repo := workspaceTempDir(t)
	workspaceGit(t, ctx, repo, "init", "-q")
	workspaceGit(t, ctx, repo, "config", "user.email", "fixture@example.invalid")
	workspaceGit(t, ctx, repo, "config", "user.name", "Fixture")
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("ignored\n"), 0600); err != nil {
		t.Fatal(err)
	}
	workspaceGit(t, ctx, repo, "add", ".gitignore")
	workspaceGit(t, ctx, repo, "commit", "-qm", "base")
	base := workspaceGit(t, ctx, repo, "rev-parse", "HEAD")
	for _, kind := range []string{"clean", "untracked", "ignored", "committed"} {
		t.Run(kind, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			b.create = func(ctx context.Context, r NativeWorkspaceRequest) (NativeWorkspaceReceipt, error) {
				if r.SourceDirectory != repo {
					t.Fatal("native source checkout missing")
				}
				cmd := exec.CommandContext(ctx, "git", "-C", r.SourceDirectory, "worktree", "add", "--detach", r.Directory, base)
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("create git fixture: %v %s", err, out)
				}
				return NativeWorkspaceReceipt{ID: r.ID, Directory: r.Directory}, nil
			}
			b.inspect = func(ctx context.Context, r NativeWorkspaceReceipt) (bool, error) {
				changes := workspaceGit(t, ctx, r.Directory, "status", "--porcelain", "--ignored")
				head := workspaceGit(t, ctx, r.Directory, "rev-parse", "HEAD")
				return changes != "" || head != base, nil
			}
			b.remove = func(ctx context.Context, r NativeWorkspaceReceipt) error {
				if modified, err := b.inspect(ctx, r); err != nil || modified {
					return ErrOwnershipConflict
				}
				return exec.CommandContext(ctx, "git", "-C", repo, "worktree", "remove", r.Directory).Run()
			}
			w, err := PrepareWorkspace(ctx, b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: repo, Provider: Claude, Root: workspaceTempDir(t), Cleanup: RemoveCleanWorkspace})
			if err != nil {
				t.Fatal(err)
			}
			dir := w.Snapshot().Directory
			if kind != "clean" {
				name := kind
				if kind == "committed" {
					name = "commit.txt"
				}
				if err := os.WriteFile(filepath.Join(dir, name), []byte("work"), 0600); err != nil {
					t.Fatal(err)
				}
				if kind == "committed" {
					workspaceGit(t, ctx, dir, "add", name)
					workspaceGit(t, ctx, dir, "commit", "-qm", "new work")
				}
			}
			if err := w.Cleanup(ctx); err != nil {
				t.Fatal(err)
			}
			want := "removed"
			if kind != "clean" {
				want = "preserved_modified"
				if _, err := os.Stat(dir); err != nil {
					t.Fatal(err)
				}
			}
			if got := w.Snapshot().State; got != want {
				t.Fatalf("state %s want %s", got, want)
			}
		})
	}
}

func TestWorkspaceRejectsPlainDirectoryReplacement(t *testing.T) {
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	directory := w.Snapshot().Directory
	if err := os.Rename(directory, directory+"-original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Bind(AgentConfig{Provider: Claude}); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	if err := w.Cleanup(context.Background()); !errors.Is(err, ErrOwnershipConflict) {
		t.Fatal(err)
	}
	if b.removes.Load() != 0 {
		t.Fatal("removed replacement directory")
	}
}

func TestWorkspaceAgentReplacementDoesNotAcquireResourceLifetime(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, RemoveCleanWorkspace)
	initial := w.Snapshot()
	config, err := w.Bind(AgentConfig{Provider: Claude})
	if err != nil {
		t.Fatal(err)
	}
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"worker": config}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	for i := 0; i < 2; i++ {
		a, err := o.Start(ctx, "worker")
		if err != nil {
			t.Fatal(err)
		}
		h, err := a.Message(ctx, "work")
		if err != nil {
			a.Close()
			t.Fatal(err)
		}
		result, err := h.Wait(ctx)
		closeErr := a.Close()
		if err != nil || closeErr != nil || result.Text != initial.Directory {
			t.Fatalf("agent turn: %+v %v %v", result, err, closeErr)
		}
		s := w.Snapshot()
		if s.ID != initial.ID || s.State != "ready" || b.removes.Load() != 0 {
			t.Fatalf("agent acquired resource ownership: %+v", s)
		}
		if _, err = os.Stat(s.Directory); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Cleanup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.removes.Load() != 1 {
		t.Fatal("explicit cleanup missing")
	}
}

func TestWorkspaceBindRejectsInvalidConfigurationWithoutChangingOwnership(t *testing.T) {
	cyclic := map[string]any{}
	cyclic["sensitive-marker"] = cyclic
	tool := func(schema map[string]any) []Tool {
		return []Tool{{Name: "fixture", InputSchema: schema, Execute: func(context.Context, json.RawMessage) (any, error) { return nil, nil }}}
	}
	for _, tc := range []struct {
		name   string
		config AgentConfig
		want   error
	}{
		{"native channel", AgentConfig{Native: map[string]any{"sensitive-marker": make(chan int)}}, ErrUnsupportedFeature},
		{"native cycle", AgentConfig{Native: cyclic}, ErrUnsupportedFeature},
		{"native invalid number", AgentConfig{Native: map[string]any{"value": json.Number("sensitive-marker")}}, ErrUnsupportedFeature},
		{"output channel", AgentConfig{OutputSchema: map[string]any{"sensitive-marker": make(chan int)}}, ErrInvalidOutputSchema},
		{"output cycle", AgentConfig{OutputSchema: cyclic}, ErrInvalidOutputSchema},
		{"output malformed type", AgentConfig{OutputSchema: map[string]any{"type": 17}}, ErrInvalidOutputSchema},
		{"tool channel", AgentConfig{Tools: tool(map[string]any{"type": "object", "sensitive-marker": make(chan int)})}, ErrUnsupportedFeature},
		{"tool cycle", AgentConfig{Tools: tool(cyclic)}, ErrUnsupportedFeature},
		{"tool malformed type", AgentConfig{Tools: tool(map[string]any{"type": 17})}, ErrUnsupportedFeature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := nativeWorkspaceBackend()
			w := prepareTestWorkspace(t, b, PreserveWorkspace)
			before := w.Snapshot()
			tc.config.Provider = Claude
			bound, err := w.Bind(tc.config)
			if !errors.Is(err, tc.want) || bound.Directory != "" {
				t.Fatalf("invalid config: %+v %v", bound, err)
			}
			if strings.Contains(err.Error(), "sensitive-marker") {
				t.Fatalf("configuration content in diagnostic: %v", err)
			}
			after := w.Snapshot()
			if after.ID != before.ID || after.State != before.State || !after.NativeOwned || b.removes.Load() != 0 {
				t.Fatalf("invalid binding changed ownership: %+v", after)
			}
		})
	}
}

type workspaceJSONValue struct {
	calls *atomic.Int32
	value json.RawMessage
}

func (v workspaceJSONValue) MarshalJSON() ([]byte, error) {
	if v.calls.Add(1) != 1 {
		return nil, errors.New("source serializer called twice")
	}
	return v.value, nil
}

func TestWorkspaceBindOwnsConfigurationAndPreservesCallbacks(t *testing.T) {
	var nativeCalls, outputCalls, toolCalls atomic.Int32
	var inputCalls, questionCalls, approvalCalls, executeCalls int
	input := func(context.Context, string) (string, error) { inputCalls++; return "answer", nil }
	question := func(context.Context, QuestionRequest) (QuestionResponse, error) {
		questionCalls++
		return QuestionResponse{Canceled: true}, nil
	}
	approval := func(context.Context, ApprovalRequest) (ApprovalDecision, error) { approvalCalls++; return Deny, nil }
	execute := func(context.Context, json.RawMessage) (any, error) { executeCalls++; return "result", nil }
	original := AgentConfig{Provider: Claude, OnInput: input, OnQuestion: question, OnApproval: approval,
		Native:       map[string]any{"fixture": workspaceJSONValue{calls: &nativeCalls, value: json.RawMessage(`{"level":"source"}`)}},
		OutputSchema: map[string]any{"type": "integer", "maximum": workspaceJSONValue{calls: &outputCalls, value: json.RawMessage(`9007199254740993`)}},
		Tools:        []Tool{{Name: "fixture", Description: "original", InputSchema: map[string]any{"type": "object", "properties": workspaceJSONValue{calls: &toolCalls, value: json.RawMessage(`{"value":{"type":"string"}}`)}}, Execute: execute}},
	}
	b := nativeWorkspaceBackend()
	w := prepareTestWorkspace(t, b, PreserveWorkspace)
	before := w.Snapshot()
	bound, err := w.Bind(original)
	if err != nil {
		t.Fatal(err)
	}
	if nativeCalls.Load() != 1 || outputCalls.Load() != 1 || toolCalls.Load() != 1 {
		t.Fatalf("repeated source serialization: %d %d %d", nativeCalls.Load(), outputCalls.Load(), toolCalls.Load())
	}
	// The normalized copy must also survive the ordinary public construction path
	// without reusing user-owned marshalers or discarding its callbacks.
	o, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"worker": bound}})
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	if text, err := bound.OnInput(context.Background(), "question"); err != nil || text != "answer" {
		t.Fatalf("input callback: %q %v", text, err)
	}
	if response, err := bound.OnQuestion(context.Background(), QuestionRequest{}); err != nil || !response.Canceled {
		t.Fatalf("question callback: %+v %v", response, err)
	}
	if decision, err := bound.OnApproval(context.Background(), ApprovalRequest{}); err != nil || decision != Deny {
		t.Fatalf("approval callback: %s %v", decision, err)
	}
	if value, err := bound.Tools[0].Execute(context.Background(), nil); err != nil || value != "result" {
		t.Fatalf("tool callback: %v %v", value, err)
	}
	if inputCalls != 1 || questionCalls != 1 || approvalCalls != 1 || executeCalls != 1 {
		t.Fatal("configuration callbacks were not preserved")
	}
	data, err := json.Marshal(bound.OutputSchema)
	if err != nil || !strings.Contains(string(data), "9007199254740993") {
		t.Fatalf("output schema precision: %s %v", data, err)
	}
	bound.Native["fixture"].(map[string]any)["level"] = "changed"
	bound.Tools[0].InputSchema["properties"].(map[string]any)["value"].(map[string]any)["type"] = "number"
	bound.Tools[0].Description = "changed"
	bound.OutputSchema["maximum"] = 1
	if original.Directory != "" || original.Tools[0].Description != "original" {
		t.Fatal("binding changed caller configuration")
	}
	if _, ok := original.Native["fixture"].(workspaceJSONValue); !ok {
		t.Fatal("binding replaced caller native value")
	}
	if _, ok := original.Tools[0].InputSchema["properties"].(workspaceJSONValue); !ok {
		t.Fatal("binding replaced caller tool schema")
	}
	if _, ok := original.OutputSchema["maximum"].(workspaceJSONValue); !ok {
		t.Fatal("binding replaced caller output schema")
	}
	after := w.Snapshot()
	if after.ID != before.ID || after.State != "ready" || !after.NativeOwned || b.removes.Load() != 0 {
		t.Fatalf("configuration copying changed ownership: %+v", after)
	}
}

func TestWorkspaceBindPreservesValidLargeOutputSchemaNumbers(t *testing.T) {
	for _, maximum := range []json.Number{"9007199254740993", "1e400"} {
		t.Run(string(maximum), func(t *testing.T) {
			b := nativeWorkspaceBackend()
			original := AgentConfig{Provider: Claude, OutputSchema: map[string]any{"type": "number", "maximum": maximum}}
			baseline, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"worker": original}})
			if err != nil {
				t.Fatalf("baseline New rejected valid schema: %v", err)
			}
			defer baseline.Close()
			w := prepareTestWorkspace(t, b, PreserveWorkspace)
			bound, err := w.Bind(original)
			if err != nil {
				t.Fatalf("Bind rejected valid schema: %v", err)
			}
			data, err := json.Marshal(bound.OutputSchema)
			if err != nil || !strings.Contains(string(data), `"maximum":`+string(maximum)) {
				t.Fatalf("bound schema lost precise maximum: %s %v", data, err)
			}
			constructed, err := New(Options{Backend: b, Agents: map[string]AgentConfig{"worker": bound}})
			if err != nil {
				t.Fatalf("New rejected bound schema: %v", err)
			}
			defer constructed.Close()
			bound.OutputSchema["maximum"] = 0
			if original.OutputSchema["maximum"] != maximum {
				t.Fatal("bound schema aliases caller document")
			}
		})
	}
}
