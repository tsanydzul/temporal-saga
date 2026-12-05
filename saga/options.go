package saga

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type options struct {
	parallel            bool
	maxConcurrency      int
	continueOnError     bool
	disconnectedContext bool
	activityOptions     *workflow.ActivityOptions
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

// WithActivityOptions sets default workflow.ActivityOptions applied to all
// compensation activities unless overridden at the step level.
func WithActivityOptions(ao workflow.ActivityOptions) Option {
	copied := ao
	return func(o *options) {
		o.activityOptions = &copied
	}
}

type stepOptions struct {
	activityOptions *workflow.ActivityOptions
	timeout         time.Duration
	retryPolicy     *temporal.RetryPolicy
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

// WithStepTimeout sets StartToCloseTimeout for a single compensation step.
// If the step also specifies WithStepActivityOptions, this overrides its
// StartToCloseTimeout.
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
