package agents

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// WorkspaceMode distinguishes caller-prepared directories from native creation.
// Neither mode is an OS sandbox or a promise that tools cannot leave the directory.
type WorkspaceMode string

const (
	CallerWorkspace WorkspaceMode = "caller"
	NativeWorkspace WorkspaceMode = "native"
)

// WorkspaceCleanup is explicit resource policy, independent of Agent.Close.
type WorkspaceCleanup string

const (
	PreserveWorkspace    WorkspaceCleanup = "preserve"
	RemoveCleanWorkspace WorkspaceCleanup = "remove_clean"
)

type WorkspaceOptions struct {
	Mode     WorkspaceMode
	Provider Provider
	// Directory is an existing caller directory. Native creation instead uses Root.
	Directory string
	// SourceDirectory is the caller-owned source checkout for native creation.
	SourceDirectory string
	// Root is an existing directory in which the SDK reserves a private container.
	Root    string
	Cleanup WorkspaceCleanup
}

// NativeWorkspaceRequest identifies exactly one new resource. A backend must
// create Directory (which does not exist yet), never reuse an existing resource,
// and must retain it until RemoveWorkspace is explicitly called. ID is an SDK
// ownership token, not a provider conversation ID. Hooks must obey this contract.
type NativeWorkspaceRequest struct {
	SourceDirectory string
	ID              string
	Provider        Provider
	Directory       string
}

// NativeWorkspaceReceipt proves which creation request succeeded. On partial
// failure return the receipt as well as an error if ownership is established.
// Without a matching receipt the SDK will never authorize native cleanup.
type NativeWorkspaceReceipt struct {
	ID        string
	Directory string
}

// WorkspaceCapability is a backend's reviewed native-creation contract. Version
// and Evidence must identify the verified provider contract; availability is an
// independent cached observation. Unknown never authorizes creation.
type WorkspaceCapability struct {
	Provider   Provider
	Version    string
	Capability Capability
}

// BackendWorkspace is optional; required Backend remains unchanged. Calls must
// honor ctx, never submit model work, and never remove resources outside the
// receipt. InspectWorkspace must include untracked/ignored changes and commits
// whose removal would lose work. RemoveWorkspace must atomically refuse removal
// if the workspace is modified, borrowed, replaced, or owned by another request.
// It must never automatically replay an uncertain native effect.
type BackendWorkspace interface {
	WorkspaceCapability(Provider) (WorkspaceCapability, error)
	CreateWorkspace(context.Context, NativeWorkspaceRequest) (NativeWorkspaceReceipt, error)
	InspectWorkspace(context.Context, NativeWorkspaceReceipt) (modified bool, err error)
	RemoveWorkspace(context.Context, NativeWorkspaceReceipt) error
}

// WorkspaceSnapshot is an owned observation; paths remain available after a
// failure or cancellation. SDKCreated describes the reserved container only;
// NativeOwned records a validated native creation receipt independently.
type WorkspaceSnapshot struct {
	SourceDirectory string
	ID              string
	Mode            WorkspaceMode
	Provider        Provider
	Directory       string
	Container       string
	Cleanup         WorkspaceCleanup
	SDKCreated      bool
	NativeOwned     bool
	State           string
	Modified        *bool
	Err             error
}

// Workspace owns only resources it explicitly created. It never owns an Agent.
// Quiesce all users before Cleanup; callbacks run outside the snapshot lock.
// The caller must protect the workspace root from concurrent filesystem mutation
// by other processes. Identity checks reject observed swaps, not OS-level attacks.
type Workspace struct {
	mu                                     sync.Mutex
	gate                                   chan struct{}
	snapshot                               WorkspaceSnapshot
	backend                                BackendWorkspace
	root                                   string
	rootInfo, containerInfo, directoryInfo os.FileInfo
	receipt                                NativeWorkspaceReceipt
	sourceInfo                             os.FileInfo
	nativeRemoved                          bool
}

// PrepareWorkspace binds a caller directory or requests capability-gated native
// isolation. Once a container is created, failures return a nonnil handle so the
// caller can inspect leftovers and explicitly clean them when ownership permits.
// No cleanup happens on failure, cancellation, agent closure, or finalization.
func PrepareWorkspace(ctx context.Context, backend Backend, options WorkspaceOptions) (*Workspace, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if options.Cleanup == "" {
		options.Cleanup = PreserveWorkspace
	}
	if options.Cleanup != PreserveWorkspace && options.Cleanup != RemoveCleanWorkspace {
		return nil, typed(ErrUnsupportedFeature, "invalid workspace cleanup policy")
	}
	w := &Workspace{gate: make(chan struct{}, 1), snapshot: WorkspaceSnapshot{ID: newID(), Mode: options.Mode, Provider: options.Provider, Cleanup: options.Cleanup, State: "ready"}}
	switch options.Mode {
	case CallerWorkspace:
		if options.Root != "" || options.SourceDirectory != "" {
			return nil, typed(ErrOwnershipConflict, "caller workspace cannot request a creation root")
		}
		path, info, err := workspaceDirectory(options.Directory)
		if err != nil {
			return nil, err
		}
		w.snapshot.Directory, w.directoryInfo = path, info
		return w, nil
	case NativeWorkspace:
		if options.Provider != Codex && options.Provider != Claude && options.Provider != Antigravity {
			return nil, typed(ErrUnsupportedFeature, "unsupported native workspace provider")
		}
		if options.Directory != "" {
			return nil, typed(ErrOwnershipConflict, "native workspace cannot borrow a directory")
		}
		b, ok := backend.(BackendWorkspace)
		if !ok {
			return nil, typed(ErrUnsupportedFeature, "backend has no reviewed native workspace contract")
		}
		capability, err := b.WorkspaceCapability(options.Provider)
		if err != nil {
			return nil, err
		}
		c := capability.Capability
		if c.Support == SupportUnknown || c.Support == "" {
			return nil, typed(ErrUnavailable, "native workspace support is unknown")
		}
		if capability.Provider != options.Provider || capability.Version == "" || c.Feature != FeatureWorkspaceIsolation || c.Evidence == "" || c.Support != SupportSupported {
			return nil, typed(ErrUnsupportedFeature, "native workspace support is not verified")
		}
		if c.Availability != AvailabilityAvailable {
			return nil, typed(ErrUnavailable, "native workspace availability is not verified")
		}
		source, sourceInfo, err := workspaceDirectory(options.SourceDirectory)
		if err != nil {
			return nil, err
		}
		root, info, err := workspaceDirectory(options.Root)
		if err != nil {
			return nil, err
		}
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		container, err := os.MkdirTemp(root, "sdk-workspace-")
		if err != nil {
			return nil, err
		}
		w.root, w.rootInfo, w.backend = root, info, b
		w.snapshot.SourceDirectory, w.sourceInfo = source, sourceInfo
		w.snapshot.Container, w.snapshot.SDKCreated = container, true
		w.snapshot.Directory = filepath.Join(container, "worktree")
		w.containerInfo, err = os.Lstat(container)
		if err != nil {
			return w, w.fail("creation_failed", err)
		}
		if err = w.validateContainer(); err != nil {
			return w, w.fail("creation_failed", err)
		}
		receipt, createErr := b.CreateWorkspace(ctx, NativeWorkspaceRequest{SourceDirectory: source, ID: w.snapshot.ID, Provider: options.Provider, Directory: w.snapshot.Directory})
		if receipt.ID == w.snapshot.ID && receipt.Directory == w.snapshot.Directory {
			w.receipt = receipt
			w.snapshot.NativeOwned = true
			path, directoryInfo, pathErr := workspaceDirectory(receipt.Directory)
			if pathErr == nil && path == w.snapshot.Directory {
				w.directoryInfo = directoryInfo
			} else if createErr == nil {
				createErr = typed(ErrOwnershipConflict, "native workspace directory is not a plain owned directory")
			}
		} else if createErr == nil {
			createErr = typed(ErrOwnershipConflict, "native workspace receipt does not match creation")
		}
		if createErr == nil {
			createErr = ctx.Err()
		}
		if createErr != nil {
			return w, w.fail("creation_failed", createErr)
		}
		if err = w.validateOwned(); err != nil {
			return w, w.fail("creation_failed", err)
		}
		return w, nil
	default:
		return nil, typed(ErrUnsupportedFeature, "explicit workspace mode is required")
	}
}

// Bind returns a copied configuration for a not-yet-started agent. A conflicting
// Directory or provider fails rather than silently moving the agent. This does
// not transfer workspace ownership or make Close perform cleanup.
func (w *Workspace) Bind(config AgentConfig) (AgentConfig, error) {
	if w == nil {
		return AgentConfig{}, ErrClosed
	}
	s := w.Snapshot()
	if s.State != "ready" {
		return AgentConfig{}, typed(ErrUnavailable, "workspace is not ready")
	}
	if config.Directory != "" && config.Directory != s.Directory {
		return AgentConfig{}, typed(ErrOwnershipConflict, "agent directory conflicts with workspace")
	}
	if s.Mode == NativeWorkspace && config.Provider != s.Provider {
		return AgentConfig{}, typed(ErrOwnershipConflict, "agent provider conflicts with native workspace")
	}
	// Caller JSON marshalers and schema validation run outside the snapshot lock.
	var err error
	config, err = copyWorkspaceConfig(config)
	if err != nil {
		return AgentConfig{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.snapshot.State != "ready" {
		return AgentConfig{}, typed(ErrUnavailable, "workspace is not ready")
	}
	path, info, err := workspaceDirectory(w.snapshot.Directory)
	if err != nil || path != w.snapshot.Directory || !os.SameFile(w.directoryInfo, info) {
		return AgentConfig{}, typed(ErrOwnershipConflict, "workspace directory was replaced")
	}
	config.Directory = w.snapshot.Directory
	return config, nil
}

// copyWorkspaceConfig validates caller-owned JSON before copying. Decode Native
// and tool schemas from that same serialization so user marshalers never run
// again during cloning; retain callbacks and the precision-preserving output
// schema document separately.
func copyWorkspaceConfig(config AgentConfig) (copied AgentConfig, err error) {
	invalid := func() error {
		return typed(ErrUnsupportedFeature, "agent configuration must contain valid JSON values and schemas")
	}
	defer func() {
		if recover() != nil {
			copied, err = AgentConfig{}, invalid()
		}
	}()
	output, err := compileOutputSchema(config.OutputSchema)
	if err != nil {
		return AgentConfig{}, outputSchemaConfigurationError(config.Provider)
	}
	if output != nil {
		config.OutputSchema = output.document
	}
	data, err := json.Marshal(config)
	if err != nil {
		return AgentConfig{}, invalid()
	}
	// Decode only fields that still need copying. OutputSchema already has a
	// precise normalized document; decoding it into interface{} would impose
	// float64 limits on otherwise valid JSON Schema numbers.
	var serialized struct {
		Native map[string]any `json:"native"`
		Tools  []Tool         `json:"tools"`
	}
	if err = json.Unmarshal(data, &serialized); err != nil {
		return AgentConfig{}, invalid()
	}
	config.Native = serialized.Native
	config.Tools = append([]Tool(nil), config.Tools...)
	for i := range config.Tools {
		config.Tools[i].InputSchema = serialized.Tools[i].InputSchema
		if err = checkToolSchema(config.Tools[i]); err != nil {
			return AgentConfig{}, invalid()
		}
	}
	return config, nil
}

func (w *Workspace) Snapshot() WorkspaceSnapshot {
	if w == nil {
		return WorkspaceSnapshot{State: "unavailable", Err: ErrClosed}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.snapshot
	if s.Modified != nil {
		value := *s.Modified
		s.Modified = &value
	}
	return s
}

func (w *Workspace) fail(state string, err error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.snapshot.State, w.snapshot.Err = state, err
	return err
}

// Cleanup applies the configured policy. Caller directories and PreserveWorkspace
// are always retained. Modified or unknown native state is retained. Failed
// cleanup remains inspectable and is not automatically retried; callers can
// explicitly retry after reconciling any uncertain native removal themselves.
func (w *Workspace) Cleanup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if w == nil {
		return ErrClosed
	}
	select {
	case w.gate <- struct{}{}:
		defer func() { <-w.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	s := w.Snapshot()
	if s.State == "removed" {
		return nil
	}
	if s.Mode == CallerWorkspace || s.Cleanup == PreserveWorkspace {
		return w.fail("preserved", nil)
	}
	if err := ctx.Err(); err != nil {
		return w.fail("cleanup_failed", err)
	}
	w.fail("cleaning", nil)
	if w.nativeRemoved {
		return w.removeContainer()
	}
	if err := w.validateOwned(); err != nil {
		return w.fail("cleanup_failed", err)
	}
	// A failed create without a native receipt permits removal of the empty SDK
	// container only. Nonempty leftovers are never recursively deleted.
	if !s.NativeOwned {
		if err := os.Remove(s.Container); err != nil {
			return w.fail("cleanup_failed", err)
		}
		return w.fail("removed", nil)
	}
	w.mu.Lock()
	w.snapshot.Modified = nil
	w.mu.Unlock()
	modified, err := w.backend.InspectWorkspace(ctx, w.receipt)
	if err != nil {
		return w.fail("cleanup_failed", err)
	}
	w.mu.Lock()
	w.snapshot.Modified = &modified
	w.mu.Unlock()
	if modified {
		return w.fail("preserved_modified", nil)
	}
	if err = ctx.Err(); err != nil {
		return w.fail("cleanup_failed", err)
	}
	if err = w.validateOwned(); err != nil {
		return w.fail("cleanup_failed", err)
	}
	if err = w.backend.RemoveWorkspace(ctx, w.receipt); err != nil {
		return w.fail("cleanup_failed", err)
	}
	if _, err = os.Lstat(s.Directory); !errors.Is(err, os.ErrNotExist) {
		return w.fail("cleanup_failed", typed(ErrOwnershipConflict, "native cleanup did not remove the owned directory"))
	}
	w.nativeRemoved = true
	return w.removeContainer()
}

func (w *Workspace) removeContainer() error {
	if err := w.validateContainer(); err != nil {
		return w.fail("cleanup_failed", err)
	}
	if err := os.Remove(w.Snapshot().Container); err != nil {
		return w.fail("cleanup_failed", err)
	}
	return w.fail("removed", nil)
}

func workspaceDirectory(path string) (string, os.FileInfo, error) {
	if path == "" || !filepath.IsAbs(path) {
		return "", nil, typed(ErrOwnershipConflict, "workspace path must be absolute")
	}
	// Inspect the original components before Clean can erase a symlink followed
	// by "..". Each preceding component must exist as a plain directory, as it
	// would when the caller's path is traversed by the filesystem.
	volume := filepath.VolumeName(path)
	walked := volume + string(os.PathSeparator)
	for _, component := range strings.Split(filepath.ToSlash(path[len(volume):]), "/") {
		switch component {
		case "", ".":
			continue
		case "..":
			walked = filepath.Dir(walked)
			continue
		}
		walked = filepath.Join(walked, component)
		info, err := os.Lstat(walked)
		if err != nil {
			return "", nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", nil, typed(ErrOwnershipConflict, "workspace path cannot contain symlinks")
		}
		if !info.IsDir() {
			return "", nil, typed(ErrOwnershipConflict, "workspace path must be a plain directory")
		}
	}
	path = filepath.Clean(path)
	canonical, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", nil, err
	}
	if canonical != path {
		return "", nil, typed(ErrOwnershipConflict, "workspace path cannot contain symlinks")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", nil, err
	}
	if !info.IsDir() {
		return "", nil, typed(ErrOwnershipConflict, "workspace path must be a plain directory")
	}
	return path, info, nil
}

func (w *Workspace) validateContainer() error {
	source, sourceInfo, err := workspaceDirectory(w.snapshot.SourceDirectory)
	if err != nil || source != w.snapshot.SourceDirectory || w.sourceInfo == nil || !os.SameFile(w.sourceInfo, sourceInfo) {
		return typed(ErrOwnershipConflict, "workspace source checkout was replaced")
	}
	root, info, err := workspaceDirectory(w.root)
	if err != nil || root != w.root || w.rootInfo == nil || !os.SameFile(w.rootInfo, info) {
		return typed(ErrOwnershipConflict, "workspace creation root was replaced")
	}
	s := w.Snapshot()
	container, info, err := workspaceDirectory(s.Container)
	if err != nil || filepath.Dir(container) != w.root || w.containerInfo == nil || !os.SameFile(w.containerInfo, info) {
		return typed(ErrOwnershipConflict, "owned workspace container was replaced")
	}
	return nil
}
func (w *Workspace) validateOwned() error {
	if err := w.validateContainer(); err != nil {
		return err
	}
	s := w.Snapshot()
	if s.NativeOwned {
		path, info, err := workspaceDirectory(s.Directory)
		if err != nil || filepath.Dir(path) != s.Container || w.directoryInfo == nil || !os.SameFile(w.directoryInfo, info) {
			return typed(ErrOwnershipConflict, "owned native workspace was replaced or is uncertain")
		}
	}
	return nil
}
