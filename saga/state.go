package saga

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// StepKind identifies the Temporal primitive used by a serialized compensation
// step so it can be restored after ContinueAsNew.
type StepKind string

const (
	StepKindActivity      StepKind = "activity"
	StepKindLocalActivity StepKind = "local_activity"
	StepKindChildWorkflow StepKind = "child_workflow"
)

// SerializedStep is a JSON-serializable representation of a pending named
// compensation step that can be passed across workflow.NewContinueAsNewError.
type SerializedStep struct {
	Name        string                `json:"name"`
	Kind        StepKind              `json:"kind"`
	Target      string                `json:"target"`
	Args        []any                 `json:"args,omitempty"`
	Timeout     time.Duration         `json:"timeout,omitempty"`
	RetryPolicy *temporal.RetryPolicy `json:"retry_policy,omitempty"`
}

// SerializedState holds all pending compensation steps and checkpoints so a
// long-lived Saga can survive ContinueAsNew without losing its rollback stack.
type SerializedState struct {
	Steps           []SerializedStep `json:"steps"`
	Checkpoints     map[string]int   `json:"checkpoints,omitempty"`
	CheckpointOrder []string         `json:"checkpoint_order,omitempty"`
}

// Export serializes all pending compensation steps and checkpoints so they can
// be passed into workflow.NewContinueAsNewError and restored in the next run.
//
// Returns ErrNonSerializableStep if any pending step was registered via AddFunc
// or a function pointer rather than a named activity/child workflow.
func (s *Saga) Export() (SerializedState, error) {
	state := SerializedState{
		Steps: make([]SerializedStep, 0, s.Len()),
	}

	// Track how many pending steps precede each original index so checkpoints
	// map accurately into the exported slice.
	pendingBefore := make([]int, len(s.steps)+1)
	pendingCount := 0
	for i, st := range s.steps {
		pendingBefore[i] = pendingCount
		if st.status != StepPending {
			continue
		}
		if st.serializable == nil {
			return SerializedState{}, fmt.Errorf("%w: %q", ErrNonSerializableStep, st.name)
		}
		copied := *st.serializable
		if len(copied.Args) > 0 {
			argsCopy := make([]any, len(copied.Args))
			copy(argsCopy, copied.Args)
			copied.Args = argsCopy
		}
		state.Steps = append(state.Steps, copied)
		pendingCount++
	}
	pendingBefore[len(s.steps)] = pendingCount

	if len(s.checkpointOrder) > 0 {
		state.Checkpoints = make(map[string]int, len(s.checkpoints))
		state.CheckpointOrder = make([]string, len(s.checkpointOrder))
		copy(state.CheckpointOrder, s.checkpointOrder)
		for _, name := range s.checkpointOrder {
			origIdx := s.checkpoints[name]
			if origIdx < 0 {
				origIdx = 0
			}
			if origIdx > len(s.steps) {
				origIdx = len(s.steps)
			}
			state.Checkpoints[name] = pendingBefore[origIdx]
		}
	}

	return state, nil
}

// Restore re-registers previously exported pending compensation steps and
// checkpoints into this Saga (typically at the start of a workflow run resumed
// via ContinueAsNew).
func (s *Saga) Restore(state SerializedState) error {
	if s.status == StatusCommitted {
		return nil
	}

	baseOffset := len(s.steps)

	for _, ss := range state.Steps {
		var stepOpts []StepOption
		if ss.Timeout > 0 {
			stepOpts = append(stepOpts, WithStepTimeout(ss.Timeout))
		}
		if ss.RetryPolicy != nil {
			stepOpts = append(stepOpts, WithStepRetryPolicy(ss.RetryPolicy))
		}

		switch ss.Kind {
		case StepKindActivity:
			s.AddNamedActivityWithOptions(ss.Name, ss.Target, ss.Args, stepOpts...)
		case StepKindLocalActivity:
			s.AddNamedLocalActivityWithOptions(ss.Name, ss.Target, ss.Args, stepOpts...)
		case StepKindChildWorkflow:
			s.AddNamedChildWorkflowWithOptions(ss.Name, ss.Target, ss.Args, stepOpts...)
		default:
			return fmt.Errorf("saga: unknown serialized step kind %q for step %q", ss.Kind, ss.Name)
		}
	}

	order := state.CheckpointOrder
	if len(order) == 0 && len(state.Checkpoints) > 0 {
		// Deterministic fallback isn't needed if CheckpointOrder is preserved,
		// but handle manually constructed states safely.
		return fmt.Errorf("saga: checkpoints provided without checkpoint_order")
	}

	for _, name := range order {
		relIdx, ok := state.Checkpoints[name]
		if !ok {
			continue
		}
		if relIdx < 0 {
			relIdx = 0
		}
		if relIdx > len(state.Steps) {
			relIdx = len(state.Steps)
		}
		if _, exists := s.checkpoints[name]; !exists {
			s.checkpointOrder = append(s.checkpointOrder, name)
		}
		s.checkpoints[name] = baseOffset + relIdx
	}

	return nil
}

func (s *Saga) incMetric(ctx workflow.Context, name string, tags map[string]string) {
	if !s.opts.metricsEnabled || ctx == nil {
		return
	}
	h := workflow.GetMetricsHandler(ctx)
	if len(tags) > 0 {
		h = h.WithTags(tags)
	}
	h.Counter(name).Inc(1)
}
