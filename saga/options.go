package saga

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// Hooks provides optional deterministic lifecycle callbacks invoked during
// compensation. Callbacks run inside the workflow context and must remain
// deterministic (e.g., logging, updating Temporal Search Attributes, or
// triggering alert activities).
type Hooks struct {
	OnCompensateStart    func(ctx workflow.Context, snap Snapshot)
	OnStepStart          func(ctx workflow.Context, stepName string)
	OnStepSuccess        func(ctx workflow.Context, stepName string)
	OnStepFailed         func(ctx workflow.Context, stepName string, err error)
	OnInterventionWait   func(ctx workflow.Context, stepNames []string)
	OnCompensateComplete func(ctx workflow.Context, snap Snapshot, err error)
}

type options struct {
	parallel            bool
	maxConcurrency      int
	continueOnError     bool
	disconnectedContext bool
	compensationTimeout time.Duration
	interventionSignal  string
	metricsEnabled      bool
	hooks               Hooks
	activityOptions     *workflow.ActivityOptions
	localActivityOpts   *workflow.LocalActivityOptions
	childWorkflowOpts   *workflow.ChildWorkflowOptions
}

func defaultOptions() options {
	return options{
		parallel:            false,
		maxConcurrency:      0, // unlimited when parallel is enabled
		continueOnError:     false,
		disconnectedContext: true,
	}
}

// Option configures a Saga instance.
type Option func(*options)

// WithParallel controls whether compensations run concurrently (true) or
// sequentially in LIFO order (false, default).
func WithParallel(parallel bool) Option {
	return func(o *options) {
		o.parallel = parallel
	}
}

// WithMaxConcurrency limits the number of compensations executed concurrently
// when parallel mode is enabled. Values <= 0 mean unlimited concurrency.
// Setting a positive value implicitly enables parallel mode.
func WithMaxConcurrency(n int) Option {
	return func(o *options) {
		if n > 0 {
			o.parallel = true
			o.maxConcurrency = n
		}
	}
}

// WithContinueOnError controls whether sequential compensation continues
// executing remaining steps if one compensation fails.
// In parallel mode, all scheduled compensations run regardless and all errors
// are collected.
func WithContinueOnError(continueOnError bool) Option {
	return func(o *options) {
		o.continueOnError = continueOnError
	}
}

// WithDisconnectedContext controls whether compensations run in a
// workflow.NewDisconnectedContext(ctx) so rollbacks still succeed when the
// parent workflow is cancelled. Defaults to true.
func WithDisconnectedContext(disconnected bool) Option {
	return func(o *options) {
		o.disconnectedContext = disconnected
	}
}

// WithCompensationTimeout sets a global deadline for a single Compensate or
// CompensateTo invocation. If exceeded, the compensation context is cancelled
// and ErrCompensationTimeout is returned.
func WithCompensationTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.compensationTimeout = d
		}
	}
}

// WithInterventionSignal enables durable Human-in-the-Loop compensation
// recovery. When a compensation step fails, instead of immediately aborting,
// the Saga transitions to StatusAwaitingIntervention and blocks on the given
// Temporal Signal channel waiting for an InterventionSignal (RETRY, SKIP, or
// ABORT).
func WithInterventionSignal(signalName string) Option {
	return func(o *options) {
		o.interventionSignal = signalName
	}
}

// WithHooks registers deterministic lifecycle callbacks invoked during
// compensation.
func WithHooks(h Hooks) Option {
	return func(o *options) {
		o.hooks = h
	}
}

// WithMetrics enables emitting replay-safe Temporal workflow metrics via
// workflow.GetMetricsHandler(ctx).
func WithMetrics(enabled bool) Option {
	return func(o *options) {
		o.metricsEnabled = enabled
	}
}

// WithActivityOptions sets default workflow.ActivityOptions applied to all
// regular activity compensations unless overridden at the step level.
func WithActivityOptions(ao workflow.ActivityOptions) Option {
	copied := ao
	return func(o *options) {
		o.activityOptions = &copied
	}
}

// WithLocalActivityOptions sets default workflow.LocalActivityOptions applied
// to all local activity compensations unless overridden at the step level.
func WithLocalActivityOptions(lao workflow.LocalActivityOptions) Option {
	copied := lao
	return func(o *options) {
		o.localActivityOpts = &copied
	}
}

// WithChildWorkflowOptions sets default workflow.ChildWorkflowOptions applied
// to all child workflow compensations unless overridden at the step level.
func WithChildWorkflowOptions(cwo workflow.ChildWorkflowOptions) Option {
	copied := cwo
	return func(o *options) {
		o.childWorkflowOpts = &copied
	}
}

type stepOptions struct {
	activityOptions   *workflow.ActivityOptions
	localActivityOpts *workflow.LocalActivityOptions
	childWorkflowOpts *workflow.ChildWorkflowOptions
	timeout           time.Duration
	retryPolicy       *temporal.RetryPolicy
}

// StepOption configures an individual compensation step.
type StepOption func(*stepOptions)

// WithStepActivityOptions overrides the ActivityOptions for a single
// compensation step.
func WithStepActivityOptions(ao workflow.ActivityOptions) StepOption {
	copied := ao
	return func(o *stepOptions) {
		o.activityOptions = &copied
	}
}

// WithStepLocalActivityOptions overrides the LocalActivityOptions for a single
// local activity compensation step.
func WithStepLocalActivityOptions(lao workflow.LocalActivityOptions) StepOption {
	copied := lao
	return func(o *stepOptions) {
		o.localActivityOpts = &copied
	}
}

// WithStepChildWorkflowOptions overrides the ChildWorkflowOptions for a single
// child workflow compensation step.
func WithStepChildWorkflowOptions(cwo workflow.ChildWorkflowOptions) StepOption {
	copied := cwo
	return func(o *stepOptions) {
		o.childWorkflowOpts = &copied
	}
}

// WithStepTimeout sets StartToCloseTimeout (or WorkflowExecutionTimeout for
// child workflows) for a single compensation step.
func WithStepTimeout(d time.Duration) StepOption {
	return func(o *stepOptions) {
		o.timeout = d
	}
}

// WithStepRetryPolicy sets the RetryPolicy for a single compensation step.
func WithStepRetryPolicy(rp *temporal.RetryPolicy) StepOption {
	return func(o *stepOptions) {
		o.retryPolicy = rp
	}
}
