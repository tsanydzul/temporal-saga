package saga

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"
)

// CompensationFunc is a custom workflow function executed during rollback.
type CompensationFunc func(ctx workflow.Context) error

type step struct {
	name       string
	fn         CompensationFunc
	opts       stepOptions
	status     StepStatus
	errMsg     string
	startedAt  *time.Time
	finishedAt *time.Time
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
// CompensateTo is called.
func (s *Saga) AddActivity(name string, activity interface{}, args ...interface{}) {
	s.AddActivityWithOptions(name, activity, args)
}

// AddActivityWithOptions registers a Temporal activity as a compensation step
// with per-step options such as custom timeout or retry policy.
func (s *Saga) AddActivityWithOptions(name string, activity interface{}, args []interface{}, stepOpts ...StepOption) {
	var cfg stepOptions
	for _, opt := range stepOpts {
		if opt != nil {
			opt(&cfg)
		}
	}
	fn := func(ctx workflow.Context) error {
		return workflow.ExecuteActivity(ctx, activity, args...).Get(ctx, nil)
	}
	s.addStep(name, fn, cfg)
}

// AddFunc registers an arbitrary deterministic workflow function as a
// compensation step. This is useful when compensation requires multiple
// activities, child workflows, or conditional logic.
func (s *Saga) AddFunc(name string, fn CompensationFunc, stepOpts ...StepOption) {
	var cfg stepOptions
	for _, opt := range stepOpts {
		if opt != nil {
			opt(&cfg)
		}
	}
	s.addStep(name, fn, cfg)
}

func (s *Saga) addStep(name string, fn CompensationFunc, cfg stepOptions) {
	if name == "" {
		name = fmt.Sprintf("step-%d", len(s.steps)+1)
	}
	s.steps = append(s.steps, &step{
		name:   name,
		fn:     fn,
		opts:   cfg,
		status: StepPending,
	})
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

// CompensateOnError runs Compensate(ctx) if workflowErr is non-nil.
// It is designed to be used with defer and a named error return value:
//
//	func MyWorkflow(ctx workflow.Context) (err error) {
//	    s := saga.New()
//	    defer func() { err = s.CompensateOnError(ctx, err) }()
//	    ...
//	}
//
// If workflowErr is nil, CompensateOnError does nothing and returns nil.
// If compensation succeeds, it returns workflowErr unchanged.
// If one or more compensations fail, it returns a *CompensationError wrapping
// both workflowErr and every failed step error.
func (s *Saga) CompensateOnError(ctx workflow.Context, workflowErr error) error {
	if workflowErr == nil {
		return nil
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
	idx, ok := s.checkpoints[checkpoint]
	if !ok {
		return fmt.Errorf("%w: %q", ErrCheckpointNotFound, checkpoint)
	}
	return s.compensateFromIndex(ctx, idx)
}

func (s *Saga) compensateFromIndex(ctx workflow.Context, startIdx int) error {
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
	compCtx := s.prepareBaseContext(ctx)

	var stepErrors []StepError
	if s.opts.parallel {
		stepErrors = s.runParallel(compCtx, toRun)
	} else {
		stepErrors = s.runSequential(compCtx, toRun)
	}

	if len(stepErrors) > 0 {
		s.status = StatusCompensationFailed
		return &CompensationError{StepErrors: stepErrors}
	}

	if s.Len() == 0 {
		s.status = StatusCompensated
	} else {
		s.status = StatusActive
	}
	return nil
}

func (s *Saga) prepareBaseContext(ctx workflow.Context) workflow.Context {
	compCtx := ctx
	if s.opts.disconnectedContext {
		compCtx, _ = workflow.NewDisconnectedContext(ctx)
	}
	if s.opts.activityOptions != nil {
		compCtx = workflow.WithActivityOptions(compCtx, *s.opts.activityOptions)
	}
	return compCtx
}

func (s *Saga) prepareStepContext(baseCtx workflow.Context, st *step) workflow.Context {
	stepCtx := baseCtx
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

func (s *Saga) runSequential(baseCtx workflow.Context, toRun []*step) []StepError {
	logger := workflow.GetLogger(baseCtx)
	var stepErrors []StepError

	for i, st := range toRun {
		stepCtx := s.prepareStepContext(baseCtx, st)
		now := workflow.Now(stepCtx)
		st.startedAt = &now
		st.status = StepCompensating

		err := st.fn(stepCtx)
		done := workflow.Now(stepCtx)
		st.finishedAt = &done

		if err != nil {
			st.status = StepFailed
			st.errMsg = err.Error()
			logger.Error("Saga compensation step failed", "step", st.name, "error", err)
			stepErrors = append(stepErrors, StepError{Name: st.name, Err: err})
			if !s.opts.continueOnError {
				for j := i + 1; j < len(toRun); j++ {
					toRun[j].status = StepSkipped
				}
				break
			}
			continue
		}

		st.status = StepCompensated
	}

	return stepErrors
}

type parallelResult struct {
	err        error
	startedAt  time.Time
	finishedAt time.Time
}

func (s *Saga) runParallel(baseCtx workflow.Context, toRun []*step) []StepError {
	logger := workflow.GetLogger(baseCtx)
	results := make([]parallelResult, len(toRun))
	wg := workflow.NewWaitGroup(baseCtx)

	var sem workflow.Channel
	if s.opts.maxConcurrency > 0 {
		sem = workflow.NewBufferedChannel(baseCtx, s.opts.maxConcurrency)
	}

	for i, st := range toRun {
		idx := i
		stepRef := st
		stepRef.status = StepCompensating

		if sem != nil {
			sem.Send(baseCtx, struct{}{})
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
	for i, st := range toRun {
		res := results[i]
		started := res.startedAt
		finished := res.finishedAt
		st.startedAt = &started
		st.finishedAt = &finished

		if res.err != nil {
			st.status = StepFailed
			st.errMsg = res.err.Error()
			logger.Error("Saga parallel compensation step failed", "step", st.name, "error", res.err)
			stepErrors = append(stepErrors, StepError{Name: st.name, Err: res.err})
		} else {
			st.status = StepCompensated
		}
	}

	return stepErrors
}
