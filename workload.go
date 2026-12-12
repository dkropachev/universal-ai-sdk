package agents

import (
	"context"
	"runtime"
	"sort"
	"sync"
)

// ErrQueueFull rejects a message before acceptance, without a task or ledger row.
var ErrQueueFull = typed(ErrBackpressure, "agent message queue is full")

// QueueStatus counts accepted work at one instant. Queued messages have no
// execution slots, including a head waiting for admission. Running messages
// hold global/provider slots through Backend.Run and output validation.
// Finalizing messages are publishing accounting and their terminal outcome;
// they hold no execution slots. Completed outcomes are excluded.
type QueueStatus struct {
	Queued     int `json:"queued"`
	Running    int `json:"running"`
	Finalizing int `json:"finalizing"`
}

// AgentStatus describes one independent agent instance. AgentID is its logical
// SDK identity, never a native conversation ID. Closed means shutdown has begun.
type AgentStatus struct {
	QueueStatus
	AgentID  string   `json:"agentId"`
	Agent    string   `json:"agent"`
	Provider Provider `json:"provider"`
	Closed   bool     `json:"closed"`
}

// WorkloadStatus is an independent snapshot of currently owned instances. Totals,
// agent rows and provider rows describe the same instant. Released instances
// and completed outcome history are excluded. Agents are sorted by AgentID.
type WorkloadStatus struct {
	QueueStatus
	Agents    []AgentStatus            `json:"agents"`
	Providers map[Provider]QueueStatus `json:"providers"`
}

// AgentDetails adds accepted-task identities to the comparable AgentStatus.
// Tasks are independent copies, sorted by TaskID, and exclude completed work.
type AgentDetails struct {
	AgentStatus
	Tasks []TaskStatus `json:"tasks,omitempty"`
}

// WorkloadDetails reports counts, instance identities, and unfinished task
// identities from the same locked instant. Agents are sorted by AgentID.
// Returned task slices and provider maps are independent copies.
type WorkloadDetails struct {
	QueueStatus
	Agents    []AgentDetails           `json:"agents"`
	Providers map[Provider]QueueStatus `json:"providers"`
}

type agentWork struct {
	status AgentStatus
	tasks  map[string]TaskStatus
}

// TaskStatus identifies one accepted, unfinished message. State is queued,
// running, or finalizing, with the same meaning as QueueStatus counters.
type TaskStatus struct {
	Correlation
	TaskID string `json:"taskId"`
	State  string `json:"state"`
}

func (a *agentWork) snapshot() AgentDetails {
	row := AgentDetails{AgentStatus: a.status}
	for _, task := range a.tasks {
		row.Tasks = append(row.Tasks, task)
	}
	sort.Slice(row.Tasks, func(i, j int) bool { return row.Tasks[i].TaskID < row.Tasks[j].TaskID })
	return row
}

func (a *agentWork) taskState(id, state string) {
	task := a.tasks[id]
	task.State = state
	a.tasks[id] = task
}

type admissionWaiter struct {
	ctx         context.Context
	taskID      string
	agent       *agentWork
	ready       chan struct{}
	resolved    bool
	err         error
	reservation *spendingReservation
}

// workload owns admission and all snapshot counters. Its mutex never encloses
// user code or another SDK lock. Controller locks may precede this lock.
type workload struct {
	mu             sync.Mutex
	queueCapacity  int
	concurrency    int
	providerLimits map[Provider]int
	running        int
	byProvider     map[Provider]int
	agents         map[string]*agentWork
	waiters        []*admissionWaiter
	spending       *spendingPolicy
}

func newWorkload(capacity, concurrency int, providers map[Provider]int) *workload {
	limits := make(map[Provider]int, len(providers))
	for provider, limit := range providers {
		limits[provider] = limit
	}
	return &workload{queueCapacity: capacity, concurrency: concurrency,
		providerLimits: limits, byProvider: make(map[Provider]int), agents: make(map[string]*agentWork)}
}

func (w *workload) register(id, name string, provider Provider) *agentWork {
	w.mu.Lock()
	defer w.mu.Unlock()
	a := &agentWork{status: AgentStatus{AgentID: id, Agent: name, Provider: provider}, tasks: make(map[string]TaskStatus)}
	w.agents[id] = a
	return a
}

func (w *workload) unregister(a *agentWork) {
	w.mu.Lock()
	delete(w.agents, a.status.AgentID)
	w.mu.Unlock()
}

func (w *workload) closeAgent(a *agentWork) {
	w.mu.Lock()
	a.status.Closed = true
	w.mu.Unlock()
}

func (w *workload) accept(a *agentWork, id string, correlation Correlation) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.queueCapacity > 0 && a.status.Queued >= w.queueCapacity {
		return ErrQueueFull
	}
	a.status.Queued++
	a.tasks[id] = TaskStatus{Correlation: correlation, TaskID: id, State: "queued"}
	return nil
}

func (w *workload) acquire(ctx context.Context, a *agentWork, id string) (*spendingReservation, error) {
	w.mu.Lock()
	if err := ctx.Err(); err != nil {
		w.mu.Unlock()
		return nil, err
	}
	waiter := &admissionWaiter{ctx: ctx, agent: a, taskID: id, ready: make(chan struct{})}
	w.waiters = append(w.waiters, waiter)
	w.grantLocked()
	w.mu.Unlock()
	select {
	case <-waiter.ready:
		return waiter.reservation, waiter.err
	case <-ctx.Done():
		w.mu.Lock()
		// A grant racing cancellation still belongs to this caller. execute
		// rechecks cancellation and releases it without starting model work.
		if waiter.resolved {
			w.mu.Unlock()
			return waiter.reservation, waiter.err
		}
		for i, pending := range w.waiters {
			if pending == waiter {
				w.removeLocked(i)
				break
			}
		}
		w.grantLocked()
		w.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (w *workload) removeLocked(i int) {
	copy(w.waiters[i:], w.waiters[i+1:])
	w.waiters[len(w.waiters)-1] = nil
	w.waiters = w.waiters[:len(w.waiters)-1]
}

func (w *workload) grantLocked() {
	// Older eligible waiters win. Skip provider-blocked work without reserving
	// a global slot, so another provider can use available capacity.
	for i := 0; i < len(w.waiters); {
		if w.running >= w.concurrency && w.spending == nil {
			break // Preserve the unlimited scheduler's full-capacity fast path.
		}
		waiter := w.waiters[i]
		if waiter.ctx.Err() != nil {
			w.removeLocked(i)
			continue
		}
		provider := waiter.agent.status.Provider
		if reason := w.spending.reason(waiter.agent.status.Agent); reason != "" {
			w.removeLocked(i)
			waiter.err = &Error{Kind: reason, Provider: safeProvider(provider), Operation: "spending_admission"}
			waiter.resolved = true
			close(waiter.ready)
			continue
		}
		if w.running >= w.concurrency {
			i++
			continue
		}
		if limit := w.providerLimits[provider]; limit > 0 && w.byProvider[provider] >= limit {
			i++
			continue
		}
		w.removeLocked(i)
		w.running++
		w.byProvider[provider]++
		waiter.agent.status.Queued--
		waiter.agent.status.Running++
		waiter.agent.taskState(waiter.taskID, "running")
		waiter.reservation = w.spending.reserve(waiter.agent.status.Agent)
		waiter.resolved = true
		close(waiter.ready)
	}
}

func (w *workload) finalize(a *agentWork, id string, admitted bool, reservation *spendingReservation, cost Spending, invoked bool) {
	w.mu.Lock()
	// Settle before releasing capacity or granting successors. Publication may
	// block later in Ledger.Record without exposing stale available allowance.
	reservation.settle(cost, invoked)
	if admitted {
		w.running--
		w.byProvider[a.status.Provider]--
		a.status.Running--
	} else {
		a.status.Queued--
	}
	a.status.Finalizing++
	a.taskState(id, "finalizing")
	w.grantLocked()
	w.mu.Unlock()
}

func (w *workload) complete(a *agentWork, id string, done chan struct{}) {
	w.mu.Lock()
	a.status.Finalizing--
	delete(a.tasks, id)
	close(done)
	w.mu.Unlock()
}

// Status returns a snapshot of this instance, including after it has closed.
func (a *Agent) Status() AgentStatus {
	defer runtime.KeepAlive(a)
	w := a.c.team.work
	w.mu.Lock()
	defer w.mu.Unlock()
	return a.c.work.status
}

// DetailedStatus returns this instance's synchronized counters and accepted
// task identities, including after closure. Status retains its comparable shape.
func (a *Agent) DetailedStatus() AgentDetails {
	defer runtime.KeepAlive(a)
	w := a.c.team.work
	w.mu.Lock()
	defer w.mu.Unlock()
	return a.c.work.snapshot()
}

func addQueueStatus(total *QueueStatus, value QueueStatus) {
	total.Queued += value.Queued
	total.Running += value.Running
	total.Finalizing += value.Finalizing
}

// Status returns one synchronized snapshot of this orchestrator's workload.
func (o *Orchestrator) Status() WorkloadStatus {
	w := o.work
	w.mu.Lock()
	defer w.mu.Unlock()
	status := WorkloadStatus{Agents: make([]AgentStatus, 0, len(w.agents)), Providers: make(map[Provider]QueueStatus)}
	for _, a := range w.agents {
		row := a.status
		status.Agents = append(status.Agents, row)
		addQueueStatus(&status.QueueStatus, row.QueueStatus)
		provider := status.Providers[row.Provider]
		addQueueStatus(&provider, row.QueueStatus)
		status.Providers[row.Provider] = provider
	}
	sort.Slice(status.Agents, func(i, j int) bool { return status.Agents[i].AgentID < status.Agents[j].AgentID })
	return status
}

// DetailedStatus returns one synchronized snapshot of this orchestrator's
// workload, with the accepted task identities for every owned instance.
func (o *Orchestrator) DetailedStatus() WorkloadDetails {
	w := o.work
	w.mu.Lock()
	defer w.mu.Unlock()
	status := WorkloadDetails{Agents: make([]AgentDetails, 0, len(w.agents)), Providers: make(map[Provider]QueueStatus)}
	for _, a := range w.agents {
		row := a.snapshot()
		status.Agents = append(status.Agents, row)
		addQueueStatus(&status.QueueStatus, row.QueueStatus)
		provider := status.Providers[row.Provider]
		addQueueStatus(&provider, row.QueueStatus)
		status.Providers[row.Provider] = provider
	}
	sort.Slice(status.Agents, func(i, j int) bool { return status.Agents[i].AgentID < status.Agents[j].AgentID })
	return status
}
