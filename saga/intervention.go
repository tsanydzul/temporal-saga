package saga

import (
	"go.temporal.io/sdk/workflow"
)

// InterventionAction specifies how an operator wants a paused Saga to handle
// failed compensation step(s).
type InterventionAction string

const (
	// InterventionRetry re-executes the failed compensation step(s).
	InterventionRetry InterventionAction = "RETRY"

	// InterventionSkip marks the failed compensation step(s) as manually
	// resolved/skipped and continues rolling back any remaining steps.
	InterventionSkip InterventionAction = "SKIP"

	// InterventionAbort stops waiting and returns a *CompensationError.
	InterventionAbort InterventionAction = "ABORT"
)

// InterventionSignal is the JSON payload sent via a Temporal Signal to resume
// a Saga paused in StatusAwaitingIntervention.
type InterventionSignal struct {
	Action InterventionAction `json:"action"`
	Reason string             `json:"reason,omitempty"`
}

func (a InterventionAction) isValid() bool {
	switch a {
	case InterventionRetry, InterventionSkip, InterventionAbort:
		return true
	default:
		return false
	}
}

// waitForIntervention pauses deterministically until a valid
// InterventionSignal arrives on the configured Temporal Signal channel or the
// compensation context is cancelled (e.g., via WithCompensationTimeout).
func (s *Saga) waitForIntervention(ctx workflow.Context, failedStepNames []string) (InterventionSignal, error) {
	logger := workflow.GetLogger(ctx)
	s.status = StatusAwaitingIntervention
	s.incMetric(ctx, "saga_intervention_requested_total", nil)

	if s.opts.hooks.OnInterventionWait != nil {
		names := make([]string, len(failedStepNames))
		copy(names, failedStepNames)
		s.opts.hooks.OnInterventionWait(ctx, names)
	}

	sigCh := workflow.GetSignalChannel(ctx, s.opts.interventionSignal)

	for {
		var sig InterventionSignal
		var cancelled bool

		sel := workflow.NewSelector(ctx)
		sel.AddReceive(sigCh, func(c workflow.ReceiveChannel, more bool) {
			c.Receive(ctx, &sig)
		})
		sel.AddReceive(ctx.Done(), func(c workflow.ReceiveChannel, more bool) {
			cancelled = true
		})
		sel.Select(ctx)

		if cancelled {
			return InterventionSignal{Action: InterventionAbort}, ctx.Err()
		}

		if !sig.Action.isValid() {
			logger.Warn(
				"Saga received unknown intervention action; continuing to wait",
				"signal", s.opts.interventionSignal,
				"action", sig.Action,
			)
			continue
		}

		return sig, nil
	}
}
