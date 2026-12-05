package saga_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/saga"
)

func baseAO() workflow.ActivityOptions {
	return workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	}
}

func TestSaga_HappyPath_NoCompensation(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var compensated bool
	compAct := func(ctx context.Context, id string) error {
		compensated = true
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("comp-1", compAct, "id-1")
		s.AddActivity("comp-2", compAct, "id-2")
		return nil
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.False(t, compensated, "compensation must not run when workflow succeeds")
}

func TestSaga_SequentialLIFO(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var order []string
	compAct := func(ctx context.Context, name string) error {
		order = append(order, name)
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("step-1", compAct, "step-1")
		s.AddActivity("step-2", compAct, "step-2")
		s.AddActivity("step-3", compAct, "step-3")

		return temporal.NewNonRetryableApplicationError("boom", "BOOM", nil)
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{"step-3", "step-2", "step-1"}, order)
}

func TestSaga_SequentialFailFast_MarksSkipped(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var order []string
	compAct := func(ctx context.Context, name string) error {
		order = append(order, name)
		if name == "step-2" {
			return temporal.NewNonRetryableApplicationError("step-2 comp failed", "COMP_ERR", nil)
		}
		return nil
	}
	env.RegisterActivity(compAct)

	var snap saga.Snapshot
	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithContinueOnError(false))
		defer func() {
			err = s.CompensateOnError(ctx, err)
			snap = s.Snapshot()
		}()

		s.AddActivity("step-1", compAct, "step-1")
		s.AddActivity("step-2", compAct, "step-2")
		s.AddActivity("step-3", compAct, "step-3")

		return errors.New("trigger rollback")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{"step-3", "step-2"}, order)

	require.Equal(t, saga.StatusCompensationFailed, snap.Status)
	require.Equal(t, saga.StepSkipped, snap.Steps[0].Status)     // step-1 skipped
	require.Equal(t, saga.StepFailed, snap.Steps[1].Status)      // step-2 failed
	require.Equal(t, saga.StepCompensated, snap.Steps[2].Status) // step-3 compensated
}

func TestSaga_SequentialContinueOnError_StructuredError(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var order []string
	compAct := func(ctx context.Context, name string) error {
		order = append(order, name)
		if name == "step-2" {
			return temporal.NewNonRetryableApplicationError("step-2 failed", "COMP_ERR", nil)
		}
		return nil
	}
	env.RegisterActivity(compAct)

	errOriginal := errors.New("ship order failed")
	var capturedErr error

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithContinueOnError(true))
		defer func() {
			err = s.CompensateOnError(ctx, err)
			capturedErr = err
		}()

		s.AddActivity("step-1", compAct, "step-1")
		s.AddActivity("step-2", compAct, "step-2")
		s.AddActivity("step-3", compAct, "step-3")

		return errOriginal
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())

	// All 3 ran despite step-2 failing.
	require.Equal(t, []string{"step-3", "step-2", "step-1"}, order)

	// Structured error supports errors.Is and errors.As.
	require.True(t, errors.Is(capturedErr, errOriginal))
	var compErr *saga.CompensationError
	require.True(t, errors.As(capturedErr, &compErr))
	require.Equal(t, errOriginal, compErr.WorkflowErr)
	require.Len(t, compErr.StepErrors, 1)
	require.Equal(t, "step-2", compErr.StepErrors[0].Name)
}

func TestSaga_ParallelWithMaxConcurrency(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var active int32
	var maxObserved int32
	var completed int32

	compAct := func(ctx context.Context, name string) error {
		cur := atomic.AddInt32(&active, 1)
		for {
			prev := atomic.LoadInt32(&maxObserved)
			if cur <= prev || atomic.CompareAndSwapInt32(&maxObserved, prev, cur) {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
		atomic.AddInt32(&active, -1)
		atomic.AddInt32(&completed, 1)
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithMaxConcurrency(2))
		defer func() { err = s.CompensateOnError(ctx, err) }()

		for _, name := range []string{"a", "b", "c", "d", "e"} {
			s.AddActivity(name, compAct, name)
		}
		return errors.New("fail")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, int32(5), atomic.LoadInt32(&completed))
	require.LessOrEqual(t, atomic.LoadInt32(&maxObserved), int32(2), "concurrency must not exceed MaxConcurrency")
}

func TestSaga_WorkflowCancellation_DisconnectedContext(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var compensated bool
	compAct := func(ctx context.Context) error {
		compensated = true
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithDisconnectedContext(true))
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("cleanup", compAct)

		// Wait until workflow is cancelled.
		return workflow.Sleep(ctx, time.Hour)
	}
	env.RegisterWorkflow(wf)

	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
	}, time.Second)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.True(t, temporal.IsCanceledError(env.GetWorkflowError()))
	require.True(t, compensated, "compensation must still run in disconnected context when workflow is cancelled")
}

func TestSaga_Checkpoints_PartialRollbackAndIdempotency(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var order []string
	compAct := func(ctx context.Context, name string) error {
		order = append(order, name)
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()

		s.AddActivity("step-1", compAct, "step-1")
		s.Checkpoint("after-step-1")
		s.AddActivity("step-2", compAct, "step-2")
		s.AddActivity("step-3", compAct, "step-3")

		// Unknown checkpoint returns ErrCheckpointNotFound.
		if err := s.CompensateTo(ctx, "does-not-exist"); !errors.Is(err, saga.ErrCheckpointNotFound) {
			return errors.New("expected ErrCheckpointNotFound")
		}

		// Partial rollback: only step-3 and step-2 should run.
		if err := s.CompensateTo(ctx, "after-step-1"); err != nil {
			return err
		}

		// Calling full Compensate later should only roll back step-1 (not re-run step-2/3).
		if err := s.Compensate(ctx); err != nil {
			return err
		}

		// Calling Compensate a second time is a no-op (idempotent).
		return s.Compensate(ctx)
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, []string{"step-3", "step-2", "step-1"}, order)
}

func TestSaga_QueryHandler_Observability(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	compAct := func(ctx context.Context, name string) error {
		return nil
	}
	env.RegisterActivity(compAct)

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		if err := s.RegisterQueryHandler(ctx, "saga_status"); err != nil {
			return err
		}
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("release-inventory", compAct, "inv-1")
		s.Checkpoint("inv-done")
		s.AddActivity("refund-payment", compAct, "pay-1")

		return errors.New("shipping failed")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())

	val, err := env.QueryWorkflow("saga_status")
	require.NoError(t, err)

	var snap saga.Snapshot
	require.NoError(t, val.Get(&snap))
	require.Equal(t, saga.StatusCompensated, snap.Status)
	require.Equal(t, 2, snap.TotalSteps)
	require.Equal(t, 2, snap.CompensatedSteps)
	require.Equal(t, 0, snap.FailedSteps)
	require.Equal(t, []string{"inv-done"}, snap.Checkpoints)
	require.Equal(t, "release-inventory", snap.Steps[0].Name)
	require.Equal(t, saga.StepCompensated, snap.Steps[0].Status)
	require.Equal(t, "refund-payment", snap.Steps[1].Name)
	require.Equal(t, saga.StepCompensated, snap.Steps[1].Status)
}

func TestSaga_StepActivityOptionsOverride(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var attempts int32
	flakyComp := func(ctx context.Context) error {
		if atomic.AddInt32(&attempts, 1) < 3 {
			return errors.New("transient error")
		}
		return nil
	}
	env.RegisterActivity(flakyComp)

	wf := func(ctx workflow.Context) (err error) {
		// Base workflow options only allow 1 attempt.
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() { err = s.CompensateOnError(ctx, err) }()

		// Override retry policy for this specific compensation step to 3 attempts.
		s.AddActivityWithOptions(
			"flaky-refund",
			flakyComp,
			nil,
			saga.WithStepTimeout(5*time.Second),
			saga.WithStepRetryPolicy(&temporal.RetryPolicy{
				InitialInterval: time.Millisecond,
				MaximumAttempts: 3,
			}),
		)

		return errors.New("trigger rollback")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, int32(3), atomic.LoadInt32(&attempts))
}
