// bindings reports upstream release drift or captures a candidate contract.
// It never edits the supported manifest or installed runtime.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

type artifact struct {
	URL        string              `json:"url"`
	Digest     string              `json:"digest"`
	Companions map[string]artifact `json:"companions"`
}

func allArtifacts(artifacts map[string]artifact) []artifact {
	var result []artifact
	for _, a := range artifacts {
		result = append(result, a)
		result = append(result, allArtifacts(a.Companions)...)
	}
	return result
}

type manifest struct {
	Bindings map[string]struct {
		Version         string              `json:"version"`
		ReleaseMetadata string              `json:"releaseMetadata"`
		Artifacts       map[string]artifact `json:"artifacts"`
	} `json:"bindings"`
}
type report struct {
	Provider string `json:"provider"`
	Pinned   string `json:"pinned"`
	Latest   string `json:"latest,omitempty"`
	Status   string `json:"status"`
	Detail   string `json:"detail,omitempty"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	manifestPath := flag.String("manifest", "bindings/manifest.json", "Reviewed binding manifest")
	output := flag.String("report", "", "Write upstream compatibility report JSON")
	capture := flag.String("capture", "", "Capture candidate provider contract (codex, claude, antigravity)")
	executable := flag.String("executable", "", "Explicit candidate executable; required for capture")
	out := flag.String("out", "", "New candidate contract directory; required for capture")
	flag.Parse()
	if *capture != "" {
		if *executable == "" || *out == "" {
			return errors.New("capture requires -executable and -out")
		}
		return captureContract(*capture, *executable, *out)
	}
	data, err := os.ReadFile(*manifestPath)
	if err != nil {
		return err
	}
	var m manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client := &http.Client{Timeout: 25 * time.Second}
	providers := []string{"codex", "claude", "antigravity"}
	var reports []report
	for _, p := range providers {
		b, ok := m.Bindings[p]
		if !ok {
			return fmt.Errorf("missing %s binding", p)
		}
		row := report{Provider: p, Pinned: b.Version, Status: "binding_metadata_verified"}
		raw, err := fetch(ctx, client, b.ReleaseMetadata)
		if err != nil {
			row.Status = "unavailable"
			row.Detail = "could not verify official pinned release metadata"
			reports = append(reports, row)
			continue
		}
		switch p {
		case "codex":
			var release struct {
				TagName string `json:"tag_name"`
				Assets  []struct {
					URL    string `json:"browser_download_url"`
					Digest string `json:"digest"`
				} `json:"assets"`
			}
			_ = json.Unmarshal(raw, &release)
			for _, a := range allArtifacts(b.Artifacts) {
				found := false
				for _, remote := range release.Assets {
					if a.URL == remote.URL && a.Digest == remote.Digest {
						found = true
					}
				}
				if !found {
					row.Status = "binding_metadata_changed"
				}
			}
			latest, e := fetch(ctx, client, "https://api.github.com/repos/openai/codex/releases/latest")
			if e == nil {
				var r struct {
					Tag string `json:"tag_name"`
				}
				_ = json.Unmarshal(latest, &r)
				row.Latest = strings.TrimPrefix(r.Tag, "rust-v")
			}
		case "claude":
			var release struct {
				Version   string `json:"version"`
				Platforms map[string]struct {
					Checksum string `json:"checksum"`
				} `json:"platforms"`
			}
			_ = json.Unmarshal(raw, &release)
			if release.Version != b.Version {
				row.Status = "binding_metadata_changed"
			}
			for arch, a := range b.Artifacts {
				platform := "linux-x64"
				if strings.HasSuffix(arch, "arm64") {
					platform = "linux-arm64"
				}
				if a.Digest != "sha256:"+release.Platforms[platform].Checksum {
					row.Status = "binding_metadata_changed"
				}
			}
			base := strings.TrimSuffix(b.ReleaseMetadata, b.Version+"/manifest.json")
			latest, e := fetch(ctx, client, base+"latest")
			if e == nil {
				row.Latest = strings.TrimSpace(string(latest))
			}
		case "antigravity":
			var release struct {
				Version string `json:"version"`
				URL     string `json:"url"`
				SHA512  string `json:"sha512"`
			}
			_ = json.Unmarshal(raw, &release)
			row.Latest = release.Version
			// This is a rolling manifest. A new release is drift, not corruption of the
			// historical pinned artifact, which remains pinned by URL and checksum.
			if release.Version == b.Version {
				a := b.Artifacts["linux/amd64"]
				if release.URL != a.URL || "sha512:"+release.SHA512 != a.Digest {
					row.Status = "binding_metadata_changed"
				}
			}
		}
		if row.Latest == "" {
			row.Status = "upstream_check_incomplete"
		} else if row.Latest != row.Pinned && row.Status == "binding_metadata_verified" {
			row.Status = "new_release_requires_contract_review"
		}
		reports = append(reports, row)
	}
	data, err = json.MarshalIndent(map[string]any{"checkedAt": time.Now().UTC(), "liveModelsTested": false, "reports": reports}, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if *output != "" {
		if err := os.WriteFile(*output, data, 0600); err != nil {
			return err
		}
	}
	fmt.Print(string(data))
	return nil
}
func fetch(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "universal-ai-sdk-binding-check")
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, errors.New("official metadata unavailable")
	}
	return io.ReadAll(io.LimitReader(res.Body, 8<<20))
}

func captureContract(provider, executable, directory string) error {
	if provider != "codex" && provider != "claude" && provider != "antigravity" {
		return errors.New("unsupported capture provider")
	}
	abs, err := filepath.Abs(executable)
	if err != nil {
		return err
	}
	if err := os.Mkdir(directory, 0700); err != nil {
		return err
	}
	state, err := os.MkdirTemp("", "universal-contract-state-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(state)
	env := append(os.Environ(), "CODEX_HOME="+filepath.Join(state, "codex"), "CLAUDE_CONFIG_DIR="+filepath.Join(state, "claude"), "ANTIGRAVITY_APP_DATA_DIR="+filepath.Join(state, "antigravity"), "DISABLE_AUTOUPDATER=1", "AGY_CLI_DISABLE_AUTO_UPDATE=1")
	// No user message is sent, and auth credentials are never read or captured.
	run := func(name string, args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, abs, args...)
		cmd.Env = env
		cmd.Stderr = io.Discard
		data, err := cmd.Output()
		if err != nil {
			return errors.New("candidate contract command failed")
		}
		return os.WriteFile(filepath.Join(directory, name), data, 0600)
	}
	if err := run("version.txt", "--version"); err != nil {
		return err
	}
	if err := run("help.txt", "--help"); err != nil {
		return err
	}
	if provider == "codex" {
		return run("schema-command.txt", "app-server", "generate-json-schema", "--out", filepath.Join(directory, "schemas"))
	}
	args := []string{"acp", "--stdio", "--app-data-dir", filepath.Join(state, "antigravity")}
	request := map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{"protocolVersion": 1, "clientCapabilities": map[string]any{}, "clientInfo": map[string]any{"name": "universal-contract-capture", "version": "1"}}}
	if provider == "claude" {
		args = []string{"--print", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-prompt-tool=stdio"}
		request = map[string]any{"type": "control_request", "request_id": "1", "request": map[string]any{"subtype": "initialize", "hooks": map[string]any{}}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, abs, args...)
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.Stderr = io.Discard
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return errors.New("candidate process failed")
	}
	_ = json.NewEncoder(stdin).Encode(request)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	var captured map[string]any
	for scanner.Scan() {
		var f map[string]any
		if json.Unmarshal(scanner.Bytes(), &f) != nil {
			break
		}
		if provider == "antigravity" && f["id"] != nil {
			captured = f
			break
		}
		if f["type"] == "control_response" {
			response, _ := f["response"].(map[string]any)
			body, _ := response["response"].(map[string]any)
			var keys []string
			for k := range body {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			captured = map[string]any{"type": "control_response", "subtype": response["subtype"], "responseFields": keys}
			break
		}
	}
	stdin.Close()
	cancel()
	_ = cmd.Wait()
	if captured == nil {
		return errors.New("candidate initialization produced no usable contract")
	}
	data, _ := json.MarshalIndent(captured, "", "  ")
	return os.WriteFile(filepath.Join(directory, "initialize-contract.json"), append(data, '\n'), 0600)
}
