package agents

import (
	"fmt"
	"math"
	"math/big"
	"strconv"
)

// SpendingValuation selects the value used to settle an admission reservation.
// Neither value is an invoice or an allocation of a subscription fee.
type SpendingValuation string

const (
	EstimatedValuation SpendingValuation = "estimated"
	ReportedValuation  SpendingValuation = "reported"
)

type UnknownCostPolicy string

const (
	// DenyUnknownCost stops further admission in a scope after any incomplete
	// settled valuation. Available partial values remain visible.
	DenyUnknownCost UnknownCostPolicy = "deny"
	// ReserveUnknownCost retains at least the caller's reservation for an
	// incomplete valuation. This is an allowance policy, not a cost bound.
	ReserveUnknownCost UnknownCostPolicy = "reserve"
)

// SpendingLimit applies within one Orchestrator.RunID. ReservationUSD is a fixed
// caller-supplied forecast for EACH task in this scope, in the selected valuation.
// The SDK does not predict tokens, content, tools or native subagent consumption.
// LimitUSD must be finite and nonnegative; ReservationUSD must round to a positive
// value at 1e-12 USD precision. Valuation and UnknownCost must be explicit.
type SpendingLimit struct {
	LimitUSD       float64           `json:"limitUsd"`
	ReservationUSD float64           `json:"reservationUsd"`
	Valuation      SpendingValuation `json:"valuation"`
	UnknownCost    UnknownCostPolicy `json:"unknownCost"`
}

// SpendingLimits intersects the run allowance with an optional configured-name
// allowance. All independent/replacement instances of a name share its allowance.
// Nil scopes are unlimited. Limits and forecasts are copied by New.
type SpendingLimits struct {
	Run    *SpendingLimit
	Agents map[string]SpendingLimit
}

// SpendingAllowance is a snapshot of one admission scope. SpentUSD is nil when
// any settled value is unknown. KnownSpentUSD preserves the known lower bound.
// ReservedUSD covers active work; RetainedUSD covers the unknown remainder held
// by ReserveUnknownCost, so known partial values are never counted twice.
// AvailableUSD is the nonnegative allowance for NEW reservations, not known
// remaining actual spending. AmountsOverflow marks a value too large for float64;
// such lower bounds are saturated at MaxFloat64 and SpentUSD remains nil.
type SpendingAllowance struct {
	SpendingLimit
	SpentUSD        *float64 `json:"spentUsd"`
	KnownSpentUSD   float64  `json:"knownSpentUsd"`
	ReservedUSD     float64  `json:"reservedUsd"`
	RetainedUSD     float64  `json:"retainedUsd"`
	AvailableUSD    float64  `json:"availableUsd"`
	UnknownTasks    int      `json:"unknownTasks"`
	AmountsOverflow bool     `json:"amountsOverflow,omitempty"`
}

// SpendingEligibility is advisory: reading it never reserves allowance or starts
// work. Admission rechecks atomically with execution capacity. Reason is empty
// when eligible, otherwise ErrBudgetExhausted or ErrBudgetUnknownCost.
type SpendingEligibility struct {
	RunID      string             `json:"runId"`
	Agent      string             `json:"agent"`
	Eligible   bool               `json:"eligible"`
	Reason     ErrorKind          `json:"reason,omitempty"`
	Run        *SpendingAllowance `json:"run,omitempty"`
	NamedAgent *SpendingAllowance `json:"namedAgent,omitempty"`
}

// All policy mutations use workload.mu. The ledger publishes completed evidence;
// it is not a second admission owner, and its mutex is never acquired here.
type spendingPolicy struct {
	run    *spendingScope
	agents map[string]*spendingScope
}

type spendingScope struct {
	config                    SpendingLimit
	limit, forecast           *big.Rat
	known, reserved, retained big.Rat
	unknown                   int
}

type spendingReservation struct {
	scopes  []*spendingScope
	settled bool
}

func newSpendingPolicy(limits *SpendingLimits, agents map[string]AgentConfig) (*spendingPolicy, error) {
	if limits == nil || (limits.Run == nil && len(limits.Agents) == 0) {
		return nil, nil
	}
	p := &spendingPolicy{agents: make(map[string]*spendingScope, len(limits.Agents))}
	var err error
	if limits.Run != nil {
		p.run, err = newSpendingScope(*limits.Run)
		if err != nil {
			return nil, err
		}
	}
	for name, config := range limits.Agents {
		if _, ok := agents[name]; !ok {
			return nil, fmt.Errorf("spending limit requires a configured agent name")
		}
		scope, err := newSpendingScope(config)
		if err != nil {
			return nil, err
		}
		p.agents[name] = scope
	}
	return p, nil
}

func newSpendingScope(config SpendingLimit) (*spendingScope, error) {
	if !finite(config.LimitUSD) || config.LimitUSD < 0 || !finite(config.ReservationUSD) || config.ReservationUSD <= 0 || roundDollars(config.ReservationUSD) == 0 {
		return nil, fmt.Errorf("spending limit needs finite nonnegative limit and positive reservation at 1e-12 USD precision")
	}
	if config.Valuation != EstimatedValuation && config.Valuation != ReportedValuation {
		return nil, fmt.Errorf("spending limit requires estimated or reported valuation")
	}
	if config.UnknownCost != DenyUnknownCost && config.UnknownCost != ReserveUnknownCost {
		return nil, fmt.Errorf("spending limit requires deny or reserve unknown-cost policy")
	}
	config.LimitUSD, config.ReservationUSD = roundDollars(config.LimitUSD), roundDollars(config.ReservationUSD)
	return &spendingScope{config: config, limit: spendingAmount(config.LimitUSD), forecast: spendingAmount(config.ReservationUSD)}, nil
}

// Decimal arithmetic at the ledger's 1e-12 USD precision avoids floating-point
// drift at admission boundaries and overflow in sums of concurrent actual costs.
func spendingAmount(value float64) *big.Rat {
	amount, _ := new(big.Rat).SetString(strconv.FormatFloat(roundDollars(value), 'f', 12, 64))
	return amount
}

func (p *spendingPolicy) scopes(name string) []*spendingScope {
	if p == nil {
		return nil
	}
	var scopes []*spendingScope
	if p.run != nil {
		scopes = append(scopes, p.run)
	}
	if agent := p.agents[name]; agent != nil {
		scopes = append(scopes, agent)
	}
	return scopes
}

func (s *spendingScope) available() *big.Rat {
	value := new(big.Rat).Sub(s.limit, &s.known)
	value.Sub(value, &s.reserved)
	value.Sub(value, &s.retained)
	if value.Sign() < 0 {
		value.SetInt64(0)
	}
	return value
}

func (p *spendingPolicy) reason(name string) ErrorKind {
	var reason ErrorKind
	for _, s := range p.scopes(name) {
		if s.unknown > 0 && s.config.UnknownCost == DenyUnknownCost {
			return ErrBudgetUnknownCost
		}
		if s.available().Cmp(s.forecast) < 0 {
			reason = ErrBudgetExhausted
		}
	}
	return reason
}

func (p *spendingPolicy) reserve(name string) *spendingReservation {
	scopes := p.scopes(name)
	if len(scopes) == 0 {
		return nil
	}
	for _, s := range scopes {
		s.reserved.Add(&s.reserved, s.forecast)
	}
	return &spendingReservation{scopes: scopes}
}

func (r *spendingReservation) settle(cost Spending, invoked bool) {
	if r == nil || r.settled {
		return
	}
	r.settled = true
	for _, s := range r.scopes {
		s.reserved.Sub(&s.reserved, s.forecast)
		if !invoked {
			continue
		}
		complete, partial := cost.EstimatedUSD, cost.KnownEstimatedUSD
		if s.config.Valuation == ReportedValuation {
			complete, partial = cost.ReportedUSD, 0
		}
		if complete != nil {
			s.known.Add(&s.known, spendingAmount(*complete))
			continue
		}
		s.unknown++
		known := spendingAmount(partial)
		s.known.Add(&s.known, known)
		if s.config.UnknownCost == ReserveUnknownCost && known.Cmp(s.forecast) < 0 {
			s.retained.Add(&s.retained, new(big.Rat).Sub(s.forecast, known))
		}
	}
}

func (s *spendingScope) snapshot() *SpendingAllowance {
	if s == nil {
		return nil
	}
	result := &SpendingAllowance{SpendingLimit: s.config, UnknownTasks: s.unknown}
	amount := func(value *big.Rat) float64 {
		number, _ := value.Float64()
		if !finite(number) {
			result.AmountsOverflow = true
			return math.MaxFloat64
		}
		return number
	}
	result.KnownSpentUSD = amount(&s.known)
	result.ReservedUSD = amount(&s.reserved)
	result.RetainedUSD = amount(&s.retained)
	result.AvailableUSD = amount(s.available())
	if s.unknown == 0 && !result.AmountsOverflow {
		result.SpentUSD = USD(result.KnownSpentUSD)
	}
	return result
}

// SpendingEligibility reads current-run limits without inspecting credentials,
// invoking a backend, waiting for work, or reserving anything. Unknown configured
// names return an error. It remains readable after Close for final accounting.
// Old ledger runs and external Ledger.Record calls do not mutate this policy.
func (o *Orchestrator) SpendingEligibility(name string) (SpendingEligibility, error) {
	if _, ok := o.configs[name]; !ok {
		return SpendingEligibility{}, fmt.Errorf("spending eligibility requires a configured agent name")
	}
	w := o.work
	w.mu.Lock()
	defer w.mu.Unlock()
	reason := w.spending.reason(name)
	result := SpendingEligibility{RunID: o.runID, Agent: name, Eligible: reason == "", Reason: reason}
	if w.spending != nil {
		result.Run = w.spending.run.snapshot()
		result.NamedAgent = w.spending.agents[name].snapshot()
	}
	return result, nil
}
