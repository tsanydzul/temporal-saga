package saga

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"
)

// CompensationFunc is a custom workflow function executed during rollback.
type CompensationFunc func(ctx workflow.Context) error

type step struct {
	name         string
	kind         StepKind
	fn           CompensationFunc
	opts         stepOptions
	serializable *SerializedStep
	status       StepStatus
	errMsg       string
	startedAt    *time.Time
	finishedAt   *time.Time
}

// Saga manages a stack of compensating actions inside a Temporal workflow.
// All operations are deterministic and safe for Temporal workflow replay.
type Saga struct {
	opts            options
	status          Status
	steps           []*step
	checkpoints     map[string]int
	checkpointOrder []string
}

// New creates a new Saga configured with the given options.
func New(opts ...Option) *Saga {
	cfg := defaultOptions()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Saga{
		opts:        cfg,
		status:      StatusActive,
		checkpoints: make(map[string]int),
	}
}

// AddActivity registers a Temporal activity as a compensation step.
// The activity is not executed until Compensate, CompensateOnError, or
// CompensateTo is called. If activity is passed as a string name, the step is
// automatically eligible for ContinueAsNew Export/Restore.
func (s *Saga) AddActivity(name string, activity any, args ...any) {
	s.AddActivityWithOptions(name, activity, args)
}

// AddActivityWithOptions registers a Temporal activity as a compensation step
// with per-step options such as custom timeout or retry policy.
func (s *Saga) AddActivityWithOptions(name string, activity any, args []any, stepOpts ...StepOption) {
	cfg := parseStepOptions(stepOpts)
	var ser *SerializedStep
	if target, ok := activity.(string); ok && target != "" {
		ser = &SerializedStep{
			Name:        name,
			Kind:        StepKindActivity,
			Target:      target,
			Args:        args,
			Timeout:     cfg.timeout,
			RetryPolicy: cfg.retryPolicy,
		}
	}
	fn := func(ctx workflow.Context) error {
		return workflow.ExecuteActivity(ctx, activity, args...).Get(ctx, nil)
	}
	s.addStep(name, StepKindActivity, fn, cfg, ser)
}

// AddNamedActivity registers a Temporal activity by its registered string name,
// guaranteeing it can be serialized via Export and restored across
// ContinueAsNew.
func (s *Saga) AddNamedActivity(name, activityName string, args ...any) {
	s.AddNamedActivityWithOptions(name, activityName, args)
}

// AddNamedActivityWithOptions registers a named Temporal activity compensation
// with per-step options, eligible for Export/Restore across ContinueAsNew.
func (s *Saga) AddNamedActivityWithOptions(name, activityName string, args []any, stepOpts ...StepOption) {
	s.AddActivityWithOptions(name, activityName, args, stepOpts...)
}

// AddLocalActivity registers a Temporal local activity as a compensation step.
func (s *Saga) AddLocalActivity(name string, activity any, args ...any) {
	s.AddLocalActivityWithOptions(name, activity, args)
}

// AddLocalActivityWithOptions registers a Temporal local activity compensation
// step with per-step options.
func (s *Saga) AddLocalActivityWithOptions(name string, activity any, args []any, stepOpts ...StepOption) {
	cfg := parseStepOptions(stepOpts)
	var ser *SerializedStep
	if target, ok := activity.(string); ok && target != "" {
		ser = &SerializedStep{
			Name:        name,
			Kind:        StepKindLocalActivity,
			Target:      target,
			Args:        args,
			Timeout:     cfg.timeout,
			RetryPolicy: cfg.retryPolicy,
		}
	}
	fn := func(ctx workflow.Context) error {
		return workflow.ExecuteLocalActivity(ctx, activity, args...).Get(ctx, nil)
	}
	s.addStep(name, StepKindLocalActivity, fn, cfg, ser)
}

// AddNamedLocalActivity registers a Temporal local activity by string name,
// eligible for Export/Restore across ContinueAsNew.
func (s *Saga) AddNamedLocalActivity(name, activityName string, args ...any) {
	s.AddNamedLocalActivityWithOptions(name, activityName, args)
}

// AddNamedLocalActivityWithOptions registers a named local activity
// compensation with per-step options, eligible for Export/Restore.
func (s *Saga) AddNamedLocalActivityWithOptions(name, activityName string, args []any, stepOpts ...StepOption) {
	s.AddLocalActivityWithOptions(name, activityName, args, stepOpts...)
}

// AddChildWorkflow registers a Temporal child workflow as a compensation step.
func (s *Saga) AddChildWorkflow(name string, childWorkflow any, args ...any) {
	s.AddChildWorkflowWithOptions(name, childWorkflow, args)
}

// AddChildWorkflowWithOptions registers a Temporal child workflow compensation
// step with per-step options.
func (s *Saga) AddChildWorkflowWithOptions(name string, childWorkflow any, args []any, stepOpts ...StepOption) {
	cfg := parseStepOptions(stepOpts)
	var ser *SerializedStep
	if target, ok := childWorkflow.(string); ok && target != "" {
		ser = &SerializedStep{
			Name:        name,
			Kind:        StepKindChildWorkflow,
			Target:      target,
			Args:        args,
			Timeout:     cfg.timeout,
			RetryPolicy: cfg.retryPolicy,
		}
	}
	fn := func(ctx workflow.Context) error {
		return workflow.ExecuteChildWorkflow(ctx, childWorkflow, args...).Get(ctx, nil)
	}
	s.addStep(name, StepKindChildWorkflow, fn, cfg, ser)
}

// AddNamedChildWorkflow registers a Temporal child workflow by string name,
// eligible for Export/Restore across ContinueAsNew.
func (s *Saga) AddNamedChildWorkflow(name, workflowName string, args ...any) {
	s.AddNamedChildWorkflowWithOptions(name, workflowName, args)
}

// AddNamedChildWorkflowWithOptions registers a named child workflow
// compensation with per-step options, eligible for Export/Restore.
func (s *Saga) AddNamedChildWorkflowWithOptions(name, workflowName string, args []any, stepOpts ...StepOption) {
	s.AddChildWorkflowWithOptions(name, workflowName, args, stepOpts...)
}

// AddFunc registers an arbitrary deterministic workflow function as a
// compensation step. This is useful when compensation requires multiple
// activities, child workflows, or conditional logic. Note that custom closures
// cannot be serialized via Export across ContinueAsNew.
func (s *Saga) AddFunc(name string, fn CompensationFunc, stepOpts ...StepOption) {
	cfg := parseStepOptions(stepOpts)
	s.addStep(name, StepKindActivity, fn, cfg, nil)
}

func parseStepOptions(stepOpts []StepOption) stepOptions {
	var cfg stepOptions
	for _, opt := range stepOpts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

func (s *Saga) addStep(name string, kind StepKind, fn CompensationFunc, cfg stepOptions, ser *SerializedStep) {
	if s.status == StatusCommitted {
		return
	}
	if name == "" {
		name = fmt.Sprintf("step-%d", len(s.steps)+1)
	}
	if ser != nil {
		ser.Name = name
	}
	s.steps = append(s.steps, &step{
		name:         name,
		kind:         kind,
		fn:           fn,
		opts:         cfg,
		serializable: ser,
		status:       StepPending,
	})
}

// Commit marks the Saga's pivot transaction (point of no return). All pending
// steps transition to StepCommitted and subsequent calls to Compensate,
// CompensateTo, or CompensateOnError become no-ops so post-pivot failures
// never roll back finalized work.
func (s *Saga) Commit() {
	s.status = StatusCommitted
	for _, st := range s.steps {
		if st.status == StepPending {
			st.status = StepCommitted
		}
	}
}

// IsCommitted reports whether Commit has been called on this Saga.
func (s *Saga) IsCommitted() bool {
	return s.status == StatusCommitted
}

// Checkpoint records a named savepoint at the current position in the Saga.
// Calling CompensateTo(ctx, name) rolls back only the steps added after this
// checkpoint. Registering the same name again updates its position.
func (s *Saga) Checkpoint(name string) {
	if _, exists := s.checkpoints[name]; !exists {
		s.checkpointOrder = append(s.checkpointOrder, name)
	}
	s.checkpoints[name] = len(s.steps)
}

// Len returns the number of currently pending compensation steps.
func (s *Saga) Len() int {
	n := 0
	for _, st := range s.steps {
		if st.status == StepPending {
			n++
		}
	}
	return n
}

// CompensateOnError runs Compensate(ctx) if workflowErr represents a workflow
// failure. It is designed to be used with defer and a named error return value:
//
//	func MyWorkflow(ctx workflow.Context) (err error) {
//	    s := saga.New()
//	    defer func() { err = s.CompensateOnError(ctx, err) }()
//	    ...
//	}
//
// CompensateOnError is a no-op and returns workflowErr unchanged when:
//   - workflowErr is nil
//   - workflowErr is a Temporal ContinueAsNewError
//   - Commit() has already been called on the Saga
//
// If compensation succeeds, it returns workflowErr unchanged.
// If one or more compensations fail, it returns a *CompensationError wrapping
// both workflowErr and every failed step error.
func (s *Saga) CompensateOnError(ctx workflow.Context, workflowErr error) error {
	if workflowErr == nil || workflow.IsContinueAsNewError(workflowErr) || s.IsCommitted() {
		return workflowErr
	}
	compErr := s.Compensate(ctx)
	if compErr == nil {
		return workflowErr
	}
	if ce, ok := compErr.(*CompensationError); ok {
		ce.WorkflowErr = workflowErr
		return ce
	}
	return &CompensationError{
		WorkflowErr: workflowErr,
		StepErrors:  []StepError{{Name: "saga", Err: compErr}},
	}
}

// Compensate executes all pending compensation steps in reverse registration
// order (LIFO), or concurrently if WithParallel(true) was configured.
// Steps that have already been compensated are skipped, making Compensate
// idempotent if called multiple times.
func (s *Saga) Compensate(ctx workflow.Context) error {
	return s.compensateFromIndex(ctx, 0)
}

// CompensateTo rolls back only the pending compensation steps registered after
// the named checkpoint. Returns ErrCheckpointNotFound if the checkpoint does
// not exist.
func (s *Saga) CompensateTo(ctx workflow.Context, checkpoint string) error {
	if s.IsCommitted() {
		return nil
	}
	idx, ok := s.checkpoints[checkpoint]
	if !ok {
		return fmt.Errorf("%w: %q", ErrCheckpointNotFound, checkpoint)
	}
	return s.compensateFromIndex(ctx, idx)
}

func (s *Saga) compensateFromIndex(ctx workflow.Context, startIdx int) error {
	if s.IsCommitted() {
		return nil
	}

	// Collect pending steps from startIdx..end in LIFO order.
	var toRun []*step
	for i := len(s.steps) - 1; i >= startIdx; i-- {
		if s.steps[i].status == StepPending {
			toRun = append(toRun, s.steps[i])
		}
	}
	if len(toRun) == 0 {
		if startIdx == 0 && s.status == StatusActive {
			s.status = StatusCompensated
		}
		return nil
	}

	s.status = StatusCompensating
	compCtx, cleanup, timedOut := s.prepareBaseContext(ctx)
	defer cleanup()

	s.incMetric(compCtx, "saga_compensations_started_total", nil)
	if s.opts.hooks.OnCompensateStart != nil {
		s.opts.hooks.OnCompensateStart(compCtx, s.Snapshot())
	}

	var stepErrors []StepError
	if s.opts.parallel {
		stepErrors = s.runParallel(compCtx, toRun, timedOut)
	} else {
		stepErrors = s.runSequential(compCtx, toRun, timedOut)
	}

	var resultErr error
	if len(stepErrors) > 0 {
		s.status = StatusCompensationFailed
		resultErr = &CompensationError{StepErrors: stepErrors}
		s.incMetric(compCtx, "saga_compensations_completed_total", map[string]string{"status": "failed"})
	} else {
		if s.Len() == 0 {
			s.status = StatusCompensated
		} else {
			s.status = StatusActive
		}
		s.incMetric(compCtx, "saga_compensations_completed_total", map[string]string{"status": "succeeded"})
	}

	if s.opts.hooks.OnCompensateComplete != nil {
		s.opts.hooks.OnCompensateComplete(compCtx, s.Snapshot(), resultErr)
	}

	return resultErr
}

func (s *Saga) prepareBaseContext(ctx workflow.Context) (workflow.Context, func(), *bool) {
	var compCtx workflow.Context
	var cancelComp workflow.CancelFunc
	if s.opts.disconnectedContext {
		compCtx, cancelComp = workflow.NewDisconnectedContext(ctx)
	} else {
		compCtx, cancelComp = workflow.WithCancel(ctx)
	}

	if s.opts.activityOptions != nil {
		compCtx = workflow.WithActivityOptions(compCtx, *s.opts.activityOptions)
	}
	if s.opts.localActivityOpts != nil {
		compCtx = workflow.WithLocalActivityOptions(compCtx, *s.opts.localActivityOpts)
	}
	if s.opts.childWorkflowOpts != nil {
		compCtx = workflow.WithChildOptions(compCtx, *s.opts.childWorkflowOpts)
	}

	timedOut := false
	var cancelTimer workflow.CancelFunc
	if s.opts.compensationTimeout > 0 {
		var timerCtx workflow.Context
		timerCtx, cancelTimer = workflow.WithCancel(compCtx)
		workflow.Go(timerCtx, func(gCtx workflow.Context) {
			if err := workflow.NewTimer(gCtx, s.opts.compensationTimeout).Get(gCtx, nil); err == nil {
				timedOut = true
				cancelComp()
			}
		})
	}

	cleanup := func() {
		if cancelTimer != nil {
			cancelTimer()
		}
		cancelComp()
	}

	return compCtx, cleanup, &timedOut
}

func (s *Saga) prepareStepContext(baseCtx workflow.Context, st *step) workflow.Context {
	stepCtx := baseCtx

	switch st.kind {
	case StepKindLocalActivity:
		if st.opts.localActivityOpts != nil {
			lao := *st.opts.localActivityOpts
			if st.opts.timeout > 0 {
				lao.StartToCloseTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				lao.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithLocalActivityOptions(stepCtx, lao)
		}
		if st.opts.timeout > 0 || st.opts.retryPolicy != nil {
			lao := workflow.GetLocalActivityOptions(stepCtx)
			if st.opts.timeout > 0 {
				lao.StartToCloseTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				lao.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithLocalActivityOptions(stepCtx, lao)
		}
		return stepCtx

	case StepKindChildWorkflow:
		if st.opts.childWorkflowOpts != nil {
			cwo := *st.opts.childWorkflowOpts
			if st.opts.timeout > 0 {
				cwo.WorkflowExecutionTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				cwo.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithChildOptions(stepCtx, cwo)
		}
		if st.opts.timeout > 0 || st.opts.retryPolicy != nil {
			cwo := workflow.GetChildWorkflowOptions(stepCtx)
			if st.opts.timeout > 0 {
				cwo.WorkflowExecutionTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				cwo.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithChildOptions(stepCtx, cwo)
		}
		return stepCtx

	default:
		if st.opts.activityOptions != nil {
			ao := *st.opts.activityOptions
			if st.opts.timeout > 0 {
				ao.StartToCloseTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				ao.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithActivityOptions(stepCtx, ao)
		}
		if st.opts.timeout > 0 || st.opts.retryPolicy != nil {
			ao := workflow.GetActivityOptions(stepCtx)
			if st.opts.timeout > 0 {
				ao.StartToCloseTimeout = st.opts.timeout
			}
			if st.opts.retryPolicy != nil {
				ao.RetryPolicy = st.opts.retryPolicy
			}
			return workflow.WithActivityOptions(stepCtx, ao)
		}
		return stepCtx
	}
}

func (s *Saga) runSequential(baseCtx workflow.Context, toRun []*step, timedOut *bool) []StepError {
	logger := workflow.GetLogger(baseCtx)
	var stepErrors []StepError

	for i, st := range toRun {
		for {
			stepCtx := s.prepareStepContext(baseCtx, st)
			now := workflow.Now(stepCtx)
			st.startedAt = &now
			st.status = StepCompensating

			if s.opts.hooks.OnStepStart != nil {
				s.opts.hooks.OnStepStart(stepCtx, st.name)
			}

			err := st.fn(stepCtx)
			done := workflow.Now(stepCtx)
			st.finishedAt = &done

			if err == nil {
				st.status = StepCompensated
				st.errMsg = ""
				s.incMetric(baseCtx, "saga_step_compensated_total", map[string]string{"step": st.name})
				if s.opts.hooks.OnStepSuccess != nil {
					s.opts.hooks.OnStepSuccess(baseCtx, st.name)
				}
				break
			}

			if *timedOut {
				err = fmt.Errorf("%w: %v", ErrCompensationTimeout, err)
			}
			st.status = StepFailed
			st.errMsg = err.Error()
			logger.Error("Saga compensation step failed", "step", st.name, "error", err)
			s.incMetric(baseCtx, "saga_step_failed_total", map[string]string{"step": st.name})
			if s.opts.hooks.OnStepFailed != nil {
				s.opts.hooks.OnStepFailed(baseCtx, st.name, err)
			}

			if s.opts.interventionSignal != "" && !*timedOut {
				sig, waitErr := s.waitForIntervention(baseCtx, []string{st.name})
				if waitErr != nil {
					if *timedOut {
						err = fmt.Errorf("%w: %v", ErrCompensationTimeout, waitErr)
					}
					stepErrors = append(stepErrors, StepError{Name: st.name, Err: err})
					markRemainingSkipped(toRun, i+1)
					return stepErrors
				}

				switch sig.Action {
				case InterventionRetry:
					s.status = StatusCompensating
					st.errMsg = ""
					continue
				case InterventionSkip:
					s.status = StatusCompensating
					st.status = StepSkipped
					if sig.Reason != "" {
						st.errMsg = "skipped: " + sig.Reason
					} else {
						st.errMsg = ""
					}
					break
				case InterventionAbort:
					stepErrors = append(stepErrors, StepError{Name: st.name, Err: err})
					markRemainingSkipped(toRun, i+1)
					return stepErrors
				}
				break
			}

			stepErrors = append(stepErrors, StepError{Name: st.name, Err: err})
			if *timedOut || !s.opts.continueOnError {
				markRemainingSkipped(toRun, i+1)
				return stepErrors
			}
			break
		}
	}

	return stepErrors
}

func markRemainingSkipped(toRun []*step, from int) {
	for j := from; j < len(toRun); j++ {
		toRun[j].status = StepSkipped
	}
}

type parallelResult struct {
	err        error
	startedAt  time.Time
	finishedAt time.Time
}

func (s *Saga) runParallel(baseCtx workflow.Context, toRun []*step, timedOut *bool) []StepError {
	logger := workflow.GetLogger(baseCtx)
	batch := toRun

	for {
		results := make([]parallelResult, len(batch))
		wg := workflow.NewWaitGroup(baseCtx)

		var sem workflow.Channel
		if s.opts.maxConcurrency > 0 {
			sem = workflow.NewBufferedChannel(baseCtx, s.opts.maxConcurrency)
		}

		for i, st := range batch {
			if *timedOut {
				markRemainingSkipped(batch, i)
				break
			}

			idx := i
			stepRef := st

			if sem != nil {
				sem.Send(baseCtx, struct{}{})
				if *timedOut {
					sem.ReceiveAsync(nil)
					markRemainingSkipped(batch, i)
					break
				}
			}

			stepRef.status = StepCompensating

			if s.opts.hooks.OnStepStart != nil {
				s.opts.hooks.OnStepStart(baseCtx, stepRef.name)
			}

			wg.Add(1)
			workflow.Go(baseCtx, func(gCtx workflow.Context) {
				defer func() {
					if sem != nil {
						sem.ReceiveAsync(nil)
					}
					wg.Done()
				}()

				stepCtx := s.prepareStepContext(gCtx, stepRef)
				started := workflow.Now(stepCtx)
				err := stepRef.fn(stepCtx)
				finished := workflow.Now(stepCtx)

				results[idx] = parallelResult{
					err:        err,
					startedAt:  started,
					finishedAt: finished,
				}
			})
		}

		wg.Wait(baseCtx)

		var stepErrors []StepError
		var failedSteps []*step
		var failedNames []string

		for i, st := range batch {
			if st.status == StepSkipped {
				continue
			}
			res := results[i]
			started := res.startedAt
			finished := res.finishedAt
			st.startedAt = &started
			st.finishedAt = &finished

			if res.err != nil {
				err := res.err
				if *timedOut {
					err = fmt.Errorf("%w: %v", ErrCompensationTimeout, err)
				}
				st.status = StepFailed
				st.errMsg = err.Error()
				logger.Error("Saga parallel compensation step failed", "step", st.name, "error", err)
				s.incMetric(baseCtx, "saga_step_failed_total", map[string]string{"step": st.name})
				if s.opts.hooks.OnStepFailed != nil {
					s.opts.hooks.OnStepFailed(baseCtx, st.name, err)
				}
				stepErrors = append(stepErrors, StepError{Name: st.name, Err: err})
				failedSteps = append(failedSteps, st)
				failedNames = append(failedNames, st.name)
			} else {
				st.status = StepCompensated
				st.errMsg = ""
				s.incMetric(baseCtx, "saga_step_compensated_total", map[string]string{"step": st.name})
				if s.opts.hooks.OnStepSuccess != nil {
					s.opts.hooks.OnStepSuccess(baseCtx, st.name)
				}
			}
		}

		if len(failedSteps) == 0 {
			return nil
		}

		if s.opts.interventionSignal == "" || *timedOut {
			return stepErrors
		}

		sig, waitErr := s.waitForIntervention(baseCtx, failedNames)
		if waitErr != nil {
			if *timedOut {
				for i := range stepErrors {
					stepErrors[i].Err = fmt.Errorf("%w: %v", ErrCompensationTimeout, stepErrors[i].Err)
				}
			}
			return stepErrors
		}

		switch sig.Action {
		case InterventionRetry:
			s.status = StatusCompensating
			for _, st := range failedSteps {
				st.errMsg = ""
			}
			batch = failedSteps
			continue
		case InterventionSkip:
			s.status = StatusCompensating
			for _, st := range failedSteps {
				st.status = StepSkipped
				if sig.Reason != "" {
					st.errMsg = "skipped: " + sig.Reason
				} else {
					st.errMsg = ""
				}
			}
			return nil
		case InterventionAbort:
			return stepErrors
		}
	}
}
