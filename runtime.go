package agents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// SDKRuntime controls pinned, unmodified native harnesses. Directory contains
// verified executables and persistent provider state. It is not an OS sandbox.
// Configure Env before use and do not mutate the runtime while agents are alive.
type SDKRuntime struct {
	Directory     string
	Env           []string
	MaxEventBytes int
	mu            sync.Mutex
	agents        map[string]*nativeAgent
}

type nativeAgent struct {
	config              AgentConfig
	conn                *connection
	tools               *toolEndpoint
	conversation, model string
	failed              bool
	// Immutable transport capabilities captured from the actual ACP initialize.
	promptImages, promptResources bool
	gate                          sync.Mutex
	questions                     questionState
	capabilities                  capabilityCache
	router                        *nativeRouter
}

func mergeEnv(layers ...[]string) []string {
	values := map[string]string{}
	var order []string
	for _, layer := range layers {
		for _, v := range layer {
			k, x, ok := strings.Cut(v, "=")
			if ok {
				if _, exists := values[k]; !exists {
					order = append(order, k)
				}
				values[k] = x
			}
		}
	}
	result := make([]string, 0, len(order))
	for _, k := range order {
		result = append(result, k+"="+values[k])
	}
	return result
}
func envValue(env []string, key string) string {
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], key+"=") {
			return strings.TrimPrefix(env[i], key+"=")
		}
	}
	return ""
}
func (r *SDKRuntime) environment(p Provider, billing BillingMode) ([]string, error) {
	if _, ok := bindings()[p]; !ok {
		return nil, typed(ErrUnsupportedFeature, "unsupported native provider")
	}
	if r.Directory == "" {
		return nil, typed(ErrUnavailable, "SDKRuntime.Directory is required; call InstallRuntime explicitly")
	}
	root, err := filepath.Abs(r.Directory)
	if err != nil {
		return nil, err
	}
	marker, err := os.ReadFile(filepath.Join(root, ".universal-runtime"))
	if err != nil || string(marker) != runtimeMarker {
		return nil, typed(ErrUnavailable, "prepare/install a private native runtime before use")
	}
	state := filepath.Join(root, "state", string(p))
	if billing == API {
		state = filepath.Join(state, "api")
	}
	if err := os.MkdirAll(state, 0700); err != nil {
		return nil, err
	}
	env := mergeEnv(os.Environ(), r.Env)
	for _, key := range []string{"CODEX_HOME", "CLAUDE_CONFIG_DIR", "ANTIGRAVITY_APP_DATA_DIR"} {
		if envValue(r.Env, key) != "" {
			return nil, typed(ErrOwnershipConflict, fmt.Sprintf("%s conflicts with private runtime state; set SDKRuntime.Directory", key))
		}
	}
	fixed := []string{"CODEX_HOME=" + filepath.Join(root, "state", "codex"), "CLAUDE_CONFIG_DIR=" + filepath.Join(root, "state", "claude"), "ANTIGRAVITY_APP_DATA_DIR=" + filepath.Join(root, "state", "antigravity"), "DISABLE_AUTOUPDATER=1", "AGY_CLI_DISABLE_AUTO_UPDATE=1"}
	switch p {
	case Codex:
		fixed = append(fixed, "CODEX_HOME="+state)
	case Claude:
		fixed = append(fixed, "CLAUDE_CONFIG_DIR="+state)
	case Antigravity:
		fixed = append(fixed, "ANTIGRAVITY_APP_DATA_DIR="+state)
	}
	return mergeEnv(env, fixed), nil
}
func billingConflict(p Provider, billing BillingMode, env []string) error {
	keys := map[Provider][]string{Codex: {"OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN"}, Claude: {"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_USE_BEDROCK", "CLAUDE_CODE_USE_VERTEX", "CLAUDE_CODE_USE_FOUNDRY"}, Antigravity: {"GEMINI_API_KEY", "GOOGLE_API_KEY", "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_GENAI_USE_VERTEXAI"}}
	hasAPI := false
	for _, key := range keys[p] {
		if v := envValue(env, key); v != "" && v != "0" && v != "false" {
			hasAPI = true
		}
	}
	if billing == Subscription && hasAPI {
		return typed(ErrOwnershipConflict, "subscription billing conflicts with API/provider authentication in the environment; remove it explicitly or select API billing")
	}
	if billing == API && !hasAPI {
		return typed(ErrAuthenticationRequired, "API billing requires explicit API/provider credentials in SDKRuntime.Env")
	}
	if billing == API && p == Claude && envValue(env, "CLAUDE_CODE_OAUTH_TOKEN") != "" {
		return typed(ErrOwnershipConflict, "API billing conflicts with CLAUDE_CODE_OAUTH_TOKEN")
	}
	return nil
}
func (r *SDKRuntime) executable(ctx context.Context, p Provider, env []string) (string, error) {
	b, ok := bindings()[p]
	if !ok {
		return "", typed(ErrUnsupportedFeature, "unknown native provider")
	}
	a, err := platformArtifact(b, runtime.GOOS, runtime.GOARCH)
	if err != nil {
		return "", err
	}
	root, err := filepath.Abs(r.Directory)
	if err != nil {
		return "", err
	}
	path := filepath.Join(root, "providers", string(p), b.Version, b.Executable)
	if err := verifyInstalled(ctx, path, b, a, env); err != nil {
		return "", err
	}
	return path, nil
}

func (r *SDKRuntime) Start(ctx context.Context, request Request) (err error) {
	defer func() { err = nativeFailure(request.Agent.Provider, "start", err) }()
	if request.AgentID == "" {
		return typed(ErrUnsupportedFeature, "logical AgentID is required")
	}
	output, err := compileOutputSchema(request.Agent.OutputSchema)
	if err != nil {
		return outputSchemaConfigurationError(request.Agent.Provider)
	}
	if output != nil {
		request.Agent.OutputSchema = output.document
	}
	if err := validateNativeOptions(request.Agent); err != nil {
		return err
	}
	// Initialization is serialized; model work across agents remains concurrent.
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.agents == nil {
		r.agents = make(map[string]*nativeAgent)
	}
	if _, ok := r.agents[request.AgentID]; ok {
		return typed(ErrOwnershipConflict, "agent already initialized")
	}
	billing := request.Agent.Billing
	if billing == UnknownBilling || billing == "" {
		billing = Subscription
	}
	env, err := r.environment(request.Agent.Provider, billing)
	if err != nil {
		return err
	}
	if err := billingConflict(request.Agent.Provider, billing, env); err != nil {
		return err
	}
	executable, err := r.executable(ctx, request.Agent.Provider, env)
	if err != nil {
		return err
	}
	if request.Agent.Provider == Claude || (request.Agent.Provider == Antigravity && billing != API) {
		if err := nativeAuthStatus(ctx, executable, request.Agent.Provider, env, billing); err != nil {
			return err
		}
	}
	endpoint, err := openTools(request.Agent)
	if err != nil {
		return err
	}
	n := &nativeAgent{config: copyConfig(request.Agent), tools: endpoint, model: request.Agent.Model}
	n.capabilities.snapshot, _ = ReviewedCapabilities(request.Agent.Provider)
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	args := n.arguments(env)
	n.conn, err = openConnection(executable, args, env, request.Agent.Directory, request.Agent.Provider != Claude, r.MaxEventBytes, n.callback)
	if err != nil {
		endpoint.close()
		return err
	}
	n.router = newNativeRouter(n, request.AgentID)
	endpoint.mu.Lock()
	endpoint.native = n.router
	endpoint.mu.Unlock()
	stop := context.AfterFunc(startup, n.conn.close)
	switch request.Agent.Provider {
	case Codex:
		err = n.initCodex(startup, env, billing)
	case Claude:
		err = n.initClaude(startup)
	case Antigravity:
		err = n.initAntigravity(startup, env, billing)
	}
	stop()
	if startup.Err() != nil {
		err = startup.Err()
	}
	if err != nil {
		n.conn.close()
		endpoint.close()
		return err
	}
	n.router.setRoot(n.conversation)
	n.capabilityState("initialized")
	r.agents[request.AgentID] = n
	return nil
}
func (r *SDKRuntime) Run(ctx context.Context, request Request, emit func(Event)) (Response, error) {
	r.mu.Lock()
	n := r.agents[request.AgentID]
	r.mu.Unlock()
	if n == nil {
		return Response{}, &Error{Kind: ErrUnavailable, Operation: "run"}
	}
	n.gate.Lock()
	defer n.gate.Unlock()
	if n.failed {
		return Response{}, &Error{Kind: ErrConversationLost, Provider: n.config.Provider, Operation: "run"}
	}
	if ctx.Err() != nil {
		return Response{}, nativeFailure(n.config.Provider, "run", ctx.Err())
	}
	var content []ContentBlock
	if request.Content != nil {
		if request.Prompt != "" {
			return Response{}, ErrInvalidContent
		}
		var err error
		content, err = snapshotContent(ctx, n.config.Directory, request.Content)
		if err != nil {
			return Response{}, err
		}
		if err := n.checkContent(content); err != nil {
			return Response{}, err
		}
	}
	input, cleanup, err := n.nativeInput(ctx, request.Prompt, content)
	if err != nil {
		return Response{}, err
	}
	defer cleanup()
	if emit == nil {
		emit = func(Event) {}
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Only opted-in native content uses asynchronous delivery. Lifecycle and Go
	// tool callbacks retain their existing contract. A failed delivery poisons
	// this native instance below, so queued turns cannot create more workers.
	nativeEmit := func(Event) {}
	var delivery *streamDelivery
	if n.config.StreamOutput {
		delivery = newStreamDelivery(runCtx, cancel, emit)
		nativeEmit = delivery.send
	}
	callbackCtx, cancelCallbacks := context.WithCancel(runCtx)
	defer cancelCallbacks()
	turnScope, err := n.router.begin(request)
	if err != nil {
		return Response{}, nativeFailure(n.config.Provider, "run", err)
	}
	defer n.router.end(turnScope)
	n.tools.begin(callbackCtx, emit)
	n.conn.beginMessageCallbacks(callbackCtx)
	defer func() { n.conn.endMessageCallbacks(callbackCtx); n.tools.end() }()
	stop := context.AfterFunc(runCtx, n.conn.close)
	defer stop()
	var response Response
	err = nil
	switch n.config.Provider {
	case Codex:
		response, err = n.runCodex(runCtx, input.([]map[string]any), nativeEmit, turnScope)
	case Claude:
		response, err = n.runClaude(runCtx, input, nativeEmit, turnScope)
	case Antigravity:
		response, err = n.runAntigravity(runCtx, input.([]map[string]any), nativeEmit, turnScope)
	}
	// A native result ends the interaction window even while output delivery
	// drains. Late user handlers cannot answer a later message.
	cancelCallbacks()
	n.tools.end()
	if delivery != nil {
		// Native failure must also release completion from a blocked callback.
		if err != nil {
			cancel()
		}
		err = errors.Join(err, delivery.finish())
	}
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	if err != nil {
		n.failed = true
		n.capabilityState("lost")
		n.conn.close()
	}
	return response, nativeFailure(n.config.Provider, "run", err)
}
func (r *SDKRuntime) CloseAgent(ctx context.Context, id string) error {
	_, err := r.CloseAgentWithNativeChildren(ctx, id)
	return err
}

// CloseAgentWithNativeChildren closes the owned instance and hands its final
// recovery view directly to the caller, without retaining a closed-agent registry
// or waiting for observer/user callbacks. A timeout returns a lost partial view.
func (r *SDKRuntime) CloseAgentWithNativeChildren(ctx context.Context, id string) (NativeChildSnapshot, error) {
	r.mu.Lock()
	n := r.agents[id]
	delete(r.agents, id)
	r.mu.Unlock()
	if n == nil {
		return NativeChildSnapshot{}, nil
	}
	n.tools.close()
	n.conn.close()
	if n.router == nil {
		return NativeChildSnapshot{}, nil
	}
	select {
	case <-n.router.done:
		return n.router.snapshot(), nil
	case <-ctx.Done():
		return lostChildSnapshot(n.router.snapshot(), ctx.Err()), ctx.Err()
	}
}

func nativeAuthStatus(ctx context.Context, path string, p Provider, env []string, billing BillingMode) error {
	if p == Antigravity && billing == Subscription {
		if err := checkKeyringContext(ctx, env); err != nil {
			return err
		}
	}
	args := []string{"auth", "status", "--json"}
	if p == Antigravity {
		args = []string{"login", "--status"}
	}
	statusCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(statusCtx, path, args...)
	cmd.Env = env
	cmd.Stderr = io.Discard
	output, err := cmd.Output()
	// A canceled probe never establishes authentication state, even if the
	// native process wrote a valid status before it was interrupted.
	if statusCtx.Err() != nil {
		return statusCtx.Err()
	}
	if p == Claude {
		// Pinned auth status exits 0 when logged in and 1 when logged out.
		// Other process failures cannot establish authentication from stdout.
		exitCode := 0
		if err != nil {
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 1 {
				return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
			}
			exitCode = 1
		}
		var status struct {
			LoggedIn   *bool  `json:"loggedIn"`
			AuthMethod string `json:"authMethod"`
		}
		if json.Unmarshal(output, &status) != nil || status.LoggedIn == nil {
			if err != nil {
				return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
			}
			return typed(ErrProtocolFailure, "invalid native authentication status")
		}
		if !*status.LoggedIn && exitCode == 1 {
			return typed(ErrAuthenticationRequired, "Claude login unavailable or expired; run SDKRuntime.Login or explicitly provision CLAUDE_CODE_OAUTH_TOKEN")
		}
		if err != nil {
			return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
		}
		if !*status.LoggedIn {
			return typed(ErrProtocolFailure, "native authentication status and exit code disagree")
		}
		if billing == Subscription && (status.AuthMethod == "api_key" || status.AuthMethod == "apiKey") {
			return typed(ErrOwnershipConflict, "cached API authentication conflicts with subscription billing")
		}
	} else if err != nil {
		return typed(ErrUnavailable, "native login status unavailable; inspect the native application locally")
	}
	return nil
}
func checkKeyring(env []string) error { return checkKeyringContext(context.Background(), env) }
func checkKeyringContext(ctx context.Context, env []string) error {
	if envValue(env, "DBUS_SESSION_BUS_ADDRESS") == "" {
		return typed(ErrUnavailable, "Antigravity subscription login requires a Linux D-Bus session and an unlocked Secret Service keyring; start dbus-run-session and gnome-keyring or KWallet; see https://antigravity.google/docs/cli/troubleshooting/")
	}
	// Probe service availability without reading any secrets.
	if _, err := exec.LookPath("dbus-send"); err != nil {
		return typed(ErrUnavailable, "install dbus-send and a Secret Service keyring for Antigravity subscription authentication")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, "dbus-send", "--session", "--print-reply", "--dest=org.freedesktop.DBus", "/org/freedesktop/DBus", "org.freedesktop.DBus.NameHasOwner", "string:org.freedesktop.secrets")
	cmd.Env = env
	output, err := cmd.Output()
	if probeCtx.Err() != nil {
		return probeCtx.Err()
	}
	if err != nil || !strings.Contains(string(output), "boolean true") {
		return typed(ErrUnavailable, "Linux Secret Service keyring is unavailable; start and unlock gnome-keyring or KWallet in this D-Bus session")
	}
	return nil
}

type LoginMode string

const (
	LoginAutomatic LoginMode = "automatic"
	LoginHeadless  LoginMode = "headless"
)

type LoginOptions struct {
	Mode LoginMode
	// Native browser URLs and interactive prompts are written only to these
	// explicit streams (default terminal). They are never emitted as SDK events.
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
}

// Login reuses valid native subscription credentials, otherwise delegates sign-in
// to the pinned provider application. It never extracts or returns credentials.
func (r *SDKRuntime) Login(ctx context.Context, p Provider, options LoginOptions) (err error) {
	defer func() { err = nativeFailure(p, "login", err) }()
	if options.Mode == "" {
		options.Mode = LoginAutomatic
	}
	if options.Mode != LoginAutomatic && options.Mode != LoginHeadless {
		return typed(ErrUnsupportedFeature, "unsupported login mode")
	}
	env, err := r.environment(p, Subscription)
	if err != nil {
		return err
	}
	if err := billingConflict(p, Subscription, env); err != nil {
		return err
	}
	path, err := r.executable(ctx, p, env)
	if err != nil {
		return err
	}
	if p != Codex {
		if err := nativeAuthStatus(ctx, path, p, env, Subscription); err == nil {
			return nil
		} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	} else {
		n := &nativeAgent{config: AgentConfig{Provider: Codex}}
		n.conn, err = openConnection(path, []string{"app-server"}, env, "", true, r.MaxEventBytes, nil)
		if err != nil {
			return err
		}
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		err = n.codexAccount(probe, env, Subscription)
		cancel()
		n.conn.close()
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
	}
	if p == Antigravity {
		if err := checkKeyringContext(ctx, env); err != nil {
			return err
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var args []string
	switch p {
	case Codex:
		args = []string{"login"}
		if options.Mode == LoginHeadless {
			args = append(args, "--device-auth")
		}
	case Claude:
		if options.Mode == LoginHeadless {
			return typed(ErrUnsupportedFeature, "Claude 2.1.337 has no device-auth login command; run native setup-token on an interactive machine and explicitly provision CLAUDE_CODE_OAUTH_TOKEN, then call Login again")
		}
		args = []string{"auth", "login", "--claudeai"}
	case Antigravity:
		args = []string{"login"}
		if options.Mode == LoginHeadless {
			args = append(args, "--no-browser")
		}
	default:
		return typed(ErrUnsupportedFeature, "unsupported provider")
	}
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Env = env
	cmd.Stdin = options.Stdin
	if cmd.Stdin == nil {
		cmd.Stdin = os.Stdin
	}
	cmd.Stdout = options.Stdout
	if cmd.Stdout == nil {
		cmd.Stdout = os.Stdout
	}
	cmd.Stderr = options.Stderr
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	if err := cmd.Run(); err != nil {
		return errors.Join(typed(ErrNativeFailure, "native login failed; inspect the native terminal output"), ctx.Err())
	}
	if p != Codex {
		return nativeAuthStatus(ctx, path, p, env, Subscription)
	}
	return nil
}
