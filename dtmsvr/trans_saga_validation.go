package dtmsvr

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/dtm-labs/dtm/client/dtmcli"
)

// SagaOrderValidationError marks a saga order/CustomData problem as a permanent
// FAILURE.  Keeping the raw message in Error makes the HTTP, gRPC and JSON-RPC
// protocols expose exactly the same text; Unwrap preserves errors.Is(...,
// dtmcli.ErrFailure).
type SagaOrderValidationError struct {
	msg string
}

func (e *SagaOrderValidationError) Error() string {
	return e.msg
}

// Unwrap exposes dtmcli.ErrFailure.
func (e *SagaOrderValidationError) Unwrap() error {
	return dtmcli.ErrFailure
}

func sagaOrderError(format string, args ...interface{}) error {
	return &SagaOrderValidationError{msg: fmt.Sprintf("saga orders: "+format, args...)}
}

// ValidateSagaOrders validates the dependency graph without applying the
// comment-only rule that a branch id must be larger than all of its
// prerequisites.  The runtime supports reverse numeric edges such as
// {0: [1]}, so validation only checks bounds and directed acyclicity.
//
// Duplicate prerequisites are harmless and intentionally accepted here.
func ValidateSagaOrders(orders map[int][]int, stepCount int) error {
	keys := make([]int, 0, len(orders))
	for step := range orders {
		keys = append(keys, step)
	}
	sort.Ints(keys)

	for _, step := range keys {
		preBranches := orders[step]
		if step < 0 || step >= stepCount {
			return sagaOrderError("step %d is out of range for %d steps, orders: %v", step, stepCount, preBranches)
		}
		for _, pre := range preBranches {
			if pre < 0 || pre >= stepCount {
				return sagaOrderError("step %d depends on step %d, only %d steps", step, pre, stepCount)
			}
			if pre == step {
				return sagaOrderError("step %d depends on itself, orders: %v", step, preBranches)
			}
		}
	}

	state := make(map[int]byte, len(keys))
	var visit func(step int, path []int) error
	visit = func(step int, path []int) error {
		switch state[step] {
		case 1:
			cycle := append(append([]int{}, path...), step)
			return sagaOrderError("dependency cycle detected: %v", formatStepCycle(cycle))
		case 2:
			return nil
		}
		state[step] = 1
		for _, pre := range orders[step] {
			if pre < 0 || pre >= stepCount {
				// Bounds were checked above; keep the DFS defensive.
				return sagaOrderError("step %d depends on step %d, only %d steps", step, pre, stepCount)
			}
			if err := visit(pre, append(path, step)); err != nil {
				return err
			}
		}
		state[step] = 2
		return nil
	}

	for _, step := range keys {
		if state[step] == 0 {
			if err := visit(step, nil); err != nil {
				return err
			}
		}
	}
	return nil
}

func formatStepCycle(steps []int) string {
	out := ""
	for i, step := range steps {
		if i > 0 {
			out += " -> "
		}
		out += fmt.Sprintf("step %d", step)
	}
	return out
}

func decodeSagaCustom(customData string) (*cSagaCustom, error) {
	csc := &cSagaCustom{Orders: map[int][]int{}, cOrders: map[int][]int{}}
	if customData == "" {
		return csc, nil
	}
	if err := json.Unmarshal([]byte(customData), csc); err != nil {
		// Do not include customData itself: it can contain request data and the
		// validation message must never carry payloads or branch URLs.
		return nil, sagaOrderError("invalid custom data: %v", err)
	}
	if csc.Orders == nil {
		csc.Orders = map[int][]int{}
	}
	if csc.cOrders == nil {
		csc.cOrders = map[int][]int{}
	}
	return csc, nil
}

// validateSagaForSubmit applies the new-request policy.  Stored transactions
// must use prepareSagaCustomForProcess instead because old records can contain
// keys that submit-time validation now rejects.
func validateSagaForSubmit(t *TransGlobal) error {
	if t.TransType != "saga" {
		return nil
	}
	csc, err := decodeSagaCustom(t.CustomData)
	if err != nil {
		return err
	}
	if err := ValidateSagaOrders(csc.Orders, len(t.Steps)); err != nil {
		return err
	}
	if !csc.Concurrent && len(csc.Orders) > 0 {
		step, preBranches := firstSagaOrder(csc.Orders)
		return sagaOrderError("step %d has orders %v but custom data concurrent is false; orders require concurrent saga", step, preBranches)
	}
	return nil
}

func firstSagaOrder(orders map[int][]int) (int, []int) {
	keys := make([]int, 0, len(orders))
	for k := range orders {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	if len(keys) == 0 {
		return 0, nil
	}
	return keys[0], orders[keys[0]]
}

func dedupInts(in []int) []int {
	seen := make(map[int]struct{}, len(in))
	out := make([]int, 0, len(in))
	for _, v := range in {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// prepareSagaCustomForProcess decodes and repairs CustomData for an already
// stored transaction.  Out-of-range map keys are compensation-only hazards and
// are removed in memory; duplicate prerequisites are de-duplicated.  Remaining
// errors are permanent forward-progress hazards and are returned as ErrFailure.
// On a fatal error the returned csc has safe/empty order indexes so branch
// selection cannot panic while compensation converges.
func prepareSagaCustomForProcess(customData string, stepCount int) (*cSagaCustom, error) {
	csc, err := decodeSagaCustom(customData)
	if err != nil {
		safe := &cSagaCustom{Orders: map[int][]int{}, cOrders: map[int][]int{}}
		if csc != nil {
			safe.Concurrent = csc.Concurrent
		}
		return safe, err
	}

	safeOrders := make(map[int][]int, len(csc.Orders))
	keys := make([]int, 0, len(csc.Orders))
	for step := range csc.Orders {
		keys = append(keys, step)
	}
	sort.Ints(keys)
	for _, step := range keys {
		if step < 0 || step >= stepCount {
			// The forward scheduler never reads such a key; only cOrders use it
			// during compensation.  Drop it for this process call without
			// rewriting the stored CustomData.
			continue
		}
		safeOrders[step] = dedupInts(csc.Orders[step])
	}
	csc.Orders = safeOrders

	if err := ValidateSagaOrders(csc.Orders, stepCount); err != nil {
		csc.Orders = map[int][]int{}
		csc.cOrders = map[int][]int{}
		return csc, err
	}

	csc.cOrders = map[int][]int{}
	for step, preBranches := range csc.Orders {
		for _, pre := range preBranches {
			csc.cOrders[pre] = append(csc.cOrders[pre], step)
		}
	}
	return csc, nil
}
