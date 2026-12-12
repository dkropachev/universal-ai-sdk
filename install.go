package agents

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha512"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

//go:embed bindings/manifest.json
var bindingManifest []byte

type artifact struct {
	URL          string              `json:"url"`
	Digest       string              `json:"digest"`
	ArchiveEntry string              `json:"archiveEntry,omitempty"`
	Companions   map[string]artifact `json:"companions,omitempty"`
}
type binding struct {
	Version       string              `json:"version"`
	Executable    string              `json:"executable"`
	VersionOutput string              `json:"versionOutput"`
	Artifacts     map[string]artifact `json:"artifacts"`
}

func bindings() map[Provider]binding {
	var m struct {
		Bindings map[Provider]binding `json:"bindings"`
	}
	if err := json.Unmarshal(bindingManifest, &m); err != nil {
		panic(err)
	}
	return m.Bindings
}
func platformArtifact(b binding, osName, arch string) (artifact, error) {
	a, ok := b.Artifacts[osName+"/"+arch]
	if !ok {
		return a, typed(ErrUnsupportedFeature, "native runtime does not support this OS/architecture; use Linux amd64/arm64 with a pinned binding")
	}
	return a, nil
}

const runtimeMarker = "universal-ai-sdk-native-v2\n"

// PrepareRuntime initializes a private directory and records the checked-in
// bindings. It downloads nothing and refuses unrelated or legacy directories.
func PrepareRuntime(directory string) error {
	if directory == "" {
		return errors.New("runtime directory is required")
	}
	if runtime.GOOS != "linux" || (runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64") {
		return errors.New("native runtimes support Linux amd64/arm64 only")
	}
	abs, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	unlock, err := setupLock(context.Background(), abs)
	if err != nil {
		return err
	}
	defer unlock()
	return prepareRuntime(abs)
}
func prepareRuntime(directory string) error {
	entries, err := os.ReadDir(directory)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if len(entries) > 0 {
		marker, err := os.ReadFile(filepath.Join(directory, ".universal-runtime"))
		if err != nil || string(marker) != runtimeMarker {
			return errors.New("runtime directory is unrelated or uses old Node/Python adapters; choose a new private directory")
		}
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(directory, ".universal-runtime"), []byte(runtimeMarker), 0600); err != nil {
		return err
	}
	for _, name := range []string{"providers", "state"} {
		if err := os.MkdirAll(filepath.Join(directory, name), 0700); err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(directory, "bindings.json"), bindingManifest, 0600)
}

// InstallRuntime downloads exact official artifacts, checks their digest and
// version, then atomically promotes each provider. It never changes shell setup.
func InstallRuntime(ctx context.Context, directory string, providers ...Provider) error {
	if directory == "" {
		return errors.New("runtime directory is required")
	}
	abs, err := filepath.Abs(directory)
	if err != nil {
		return err
	}
	bs := bindings()
	if len(providers) == 0 {
		providers = []Provider{Codex, Claude, Antigravity}
	}
	for _, p := range providers {
		b, ok := bs[p]
		if !ok {
			return fmt.Errorf("unsupported provider %q", p)
		}
		if _, err := platformArtifact(b, runtime.GOOS, runtime.GOARCH); err != nil {
			return err
		}
	}
	unlock, err := setupLock(ctx, abs)
	if err != nil {
		return err
	}
	defer unlock()
	if err := prepareRuntime(abs); err != nil {
		return err
	}
	for _, p := range providers {
		b := bs[p]
		a, _ := platformArtifact(b, runtime.GOOS, runtime.GOARCH)
		if err := installArtifact(ctx, abs, p, b, a, http.DefaultClient); err != nil {
			return fmt.Errorf("install %s: %w", p, err)
		}
	}
	return nil
}

type installReceipt struct {
	Version        string                    `json:"version"`
	ArtifactDigest string                    `json:"artifactDigest"`
	BinaryDigest   string                    `json:"binaryDigest"`
	Companions     map[string]installReceipt `json:"companions,omitempty"`
}

func binaryDigest(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}
func verifyInstalled(ctx context.Context, path string, b binding, a artifact, env []string) error {
	data, err := os.ReadFile(filepath.Join(filepath.Dir(path), "receipt.json"))
	if err != nil {
		return typed(ErrUnavailable, "runtime not installed; run InstallRuntime explicitly")
	}
	var receipt installReceipt
	if json.Unmarshal(data, &receipt) != nil || receipt.Version != b.Version || receipt.ArtifactDigest != a.Digest {
		return typed(ErrUnavailable, "runtime receipt does not match pinned binding; remove the corrupt provider version directory and run InstallRuntime explicitly")
	}
	if err := verifyInstalledFiles(path, a, receipt); err != nil {
		return err
	}
	return verifyVersion(ctx, path, b, env)
}

func verifyInstalledFiles(path string, a artifact, receipt installReceipt) error {
	digest, err := binaryDigest(path)
	if err != nil || digest != receipt.BinaryDigest || receipt.ArtifactDigest != a.Digest {
		return typed(ErrUnavailable, "installed runtime integrity check failed; remove the corrupt provider version directory and run InstallRuntime explicitly")
	}
	for name, companion := range a.Companions {
		if name == "." || filepath.Base(name) != name {
			return typed(ErrUnavailable, "invalid required companion in pinned binding; use a reviewed SDK release and run InstallRuntime explicitly")
		}
		if err := verifyInstalledFiles(filepath.Join(filepath.Dir(path), name), companion, receipt.Companions[name]); err != nil {
			return typed(ErrUnavailable, "required runtime companion integrity check failed; remove the corrupt provider version directory and run InstallRuntime explicitly")
		}
	}
	return nil
}
func verifyVersion(ctx context.Context, path string, b binding, env []string) error {
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, path, "--version")
	cmd.Env = mergeEnv(env, []string{"DISABLE_AUTOUPDATER=1", "AGY_CLI_DISABLE_AUTO_UPDATE=1"})
	output, err := cmd.Output()
	if err != nil {
		return errors.Join(typed(ErrUnavailable, "native version check failed; check OS dependencies"), probeCtx.Err())
	}
	if strings.TrimSpace(string(output)) != b.VersionOutput {
		return typed(ErrProtocolFailure, "native version mismatch; reinstall the pinned runtime explicitly")
	}
	return nil
}
func installArtifact(ctx context.Context, root string, p Provider, b binding, a artifact, client *http.Client) error {
	installEnv := mergeEnv(os.Environ(), []string{"CODEX_HOME=" + filepath.Join(root, "state", "codex"), "CLAUDE_CONFIG_DIR=" + filepath.Join(root, "state", "claude"), "ANTIGRAVITY_APP_DATA_DIR=" + filepath.Join(root, "state", "antigravity")})
	target := filepath.Join(root, "providers", string(p), b.Version)
	executable := filepath.Join(target, b.Executable)
	if _, err := os.Stat(target); err == nil {
		if err := verifyInstalled(ctx, executable, b, a, installEnv); err != nil {
			return err
		}
		return nil
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	// Stale stages belong solely to this provider and are protected by setupLock.
	stages, _ := filepath.Glob(filepath.Join(parent, ".stage-*"))
	for _, s := range stages {
		if err := os.RemoveAll(s); err != nil {
			return err
		}
	}
	stage, err := os.MkdirTemp(parent, ".stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	receipt, err := installFiles(ctx, stage, b.Executable, a, client)
	if err != nil {
		return err
	}
	binary := filepath.Join(stage, b.Executable)
	if err := verifyVersion(ctx, binary, b, installEnv); err != nil {
		return err
	}
	receipt.Version = b.Version
	data, _ := json.Marshal(receipt)
	if err := os.WriteFile(filepath.Join(stage, "receipt.json"), data, 0600); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.Rename(stage, target)
}

func installFiles(ctx context.Context, stage, name string, a artifact, client *http.Client) (installReceipt, error) {
	receipt := installReceipt{ArtifactDigest: a.Digest}
	if name == "." || filepath.Base(name) != name || name == "receipt.json" || name == "payload" {
		return receipt, errors.New("invalid executable name in binding")
	}
	archive := filepath.Join(stage, "payload")
	if err := downloadArtifact(ctx, client, a, archive); err != nil {
		return receipt, err
	}
	binary := filepath.Join(stage, name)
	if a.ArchiveEntry != "" {
		if err := extractBinary(archive, binary, a.ArchiveEntry); err != nil {
			return receipt, err
		}
		if err := os.Remove(archive); err != nil {
			return receipt, err
		}
	} else if err := os.Rename(archive, binary); err != nil {
		return receipt, err
	}
	if err := os.Chmod(binary, 0500); err != nil {
		return receipt, err
	}
	digest, err := binaryDigest(binary)
	if err != nil {
		return receipt, err
	}
	receipt.BinaryDigest = digest
	if len(a.Companions) > 0 {
		receipt.Companions = make(map[string]installReceipt, len(a.Companions))
	}
	for companionName, companion := range a.Companions {
		child, err := installFiles(ctx, stage, companionName, companion, client)
		if err != nil {
			return receipt, fmt.Errorf("required companion %s: %w", companionName, err)
		}
		receipt.Companions[companionName] = child
	}
	return receipt, nil
}
func downloadArtifact(ctx context.Context, client *http.Client, a artifact, path string) error {
	parts := strings.SplitN(a.Digest, ":", 2)
	if len(parts) != 2 {
		return errors.New("invalid binding checksum")
	}
	var h hash.Hash
	switch parts[0] {
	case "sha256":
		h = sha256.New()
	case "sha512":
		h = sha512.New()
	default:
		return errors.New("unsupported binding checksum")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.URL, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return errors.New("runtime download failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("runtime download returned HTTP %d", res.StatusCode)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	count, copyErr := io.Copy(io.MultiWriter(f, h), io.LimitReader(res.Body, (1<<30)+1))
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		return errors.New("runtime download interrupted")
	}
	if count > 1<<30 || hex.EncodeToString(h.Sum(nil)) != parts[1] {
		return errors.New("runtime download integrity check failed")
	}
	return nil
}
func extractBinary(archive, binary, entry string) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	found := false
	for {
		header, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if header.Name != entry {
			return errors.New("unexpected file in pinned single-binary archive")
		}
		if found || header.Typeflag != tar.TypeReg || header.Size > 1<<30 {
			return errors.New("invalid runtime archive entry")
		}
		out, err := os.OpenFile(binary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0500)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, tr)
		syncErr := out.Sync()
		closeErr := out.Close()
		if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
			return err
		}
		found = true
	}
	if !found {
		return errors.New("archive missing runtime executable")
	}
	return nil
}
