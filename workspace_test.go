package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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
func prepareTestWorkspace(t *testing.T, b *workspaceBackend, cleanup WorkspaceCleanup) *Workspace {
	t.Helper()
	w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: Claude, Root: t.TempDir(), Cleanup: cleanup})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestCallerWorkspaceBindingNeverOwnsOrDeletes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	directory := t.TempDir()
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
		w, err := PrepareWorkspace(context.Background(), &SDKRuntime{}, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: p, Root: t.TempDir()})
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
			root := t.TempDir()
			w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: Claude, Root: root})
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
				s.Modified = new(bool)
				if !*w.Snapshot().Modified {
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
			w, err := PrepareWorkspace(ctx, b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: Claude, Root: t.TempDir(), Cleanup: RemoveCleanWorkspace})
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
			outside := t.TempDir()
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
			w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: Claude, Root: t.TempDir(), Cleanup: RemoveCleanWorkspace})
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
	real := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", "relative", link} {
		if _, err := PrepareWorkspace(context.Background(), nil, WorkspaceOptions{Mode: CallerWorkspace, Directory: path}); err == nil {
			t.Fatalf("accepted invalid directory %q", path)
		}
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
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Cleanup(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent cleanup did not finish")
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
	if _, err := w.Bind(AgentConfig{Provider: Claude, Directory: t.TempDir()}); !errors.Is(err, ErrOwnershipConflict) {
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
	w, err := PrepareWorkspace(context.Background(), b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: t.TempDir(), Provider: Claude, Root: t.TempDir(), Cleanup: RemoveCleanWorkspace})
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

func TestNativeWorkspaceGitFixturePreservesIgnoredChangesAndCommits(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is required for worktree fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	repo := t.TempDir()
	git(repo, "init", "-q")
	git(repo, "config", "user.email", "fixture@example.invalid")
	git(repo, "config", "user.name", "Fixture")
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("ignored\n"), 0600); err != nil {
		t.Fatal(err)
	}
	git(repo, "add", ".gitignore")
	git(repo, "commit", "-qm", "base")
	base := git(repo, "rev-parse", "HEAD")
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
				changes := git(r.Directory, "status", "--porcelain", "--ignored")
				head := git(r.Directory, "rev-parse", "HEAD")
				return changes != "" || head != base, nil
			}
			b.remove = func(ctx context.Context, r NativeWorkspaceReceipt) error {
				if modified, err := b.inspect(ctx, r); err != nil || modified {
					return ErrOwnershipConflict
				}
				return exec.CommandContext(ctx, "git", "-C", repo, "worktree", "remove", r.Directory).Run()
			}
			w, err := PrepareWorkspace(ctx, b, WorkspaceOptions{Mode: NativeWorkspace, SourceDirectory: repo, Provider: Claude, Root: t.TempDir(), Cleanup: RemoveCleanWorkspace})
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
					git(dir, "add", name)
					git(dir, "commit", "-qm", "new work")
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
