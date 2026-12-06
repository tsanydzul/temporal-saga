package saga_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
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
	require.Equal(t, 1, snap.SkippedSteps)
	require.Equal(t, 1, snap.FailedSteps)
	require.Equal(t, 1, snap.CompensatedSteps)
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

func TestSaga_ContinueAsNew_DoesNotCompensate(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var compensated bool
	compAct := func(ctx context.Context) error {
		compensated = true
		return nil
	}
	env.RegisterActivity(compAct)

	var wf func(ctx workflow.Context, iteration int) (err error)
	wf = func(ctx workflow.Context, iteration int) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("cleanup", compAct)
		return workflow.NewContinueAsNewError(ctx, wf, iteration+1)
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf, 1)
	require.True(t, env.IsWorkflowCompleted())
	require.True(t, workflow.IsContinueAsNewError(env.GetWorkflowError()))
	require.False(t, compensated, "ContinueAsNew must not trigger Saga compensation")
}

func TestSaga_Commit_PivotPreventsRollback(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var compensated bool
	compAct := func(ctx context.Context) error {
		compensated = true
		return nil
	}
	env.RegisterActivity(compAct)

	var snap saga.Snapshot
	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() {
			err = s.CompensateOnError(ctx, err)
			snap = s.Snapshot()
		}()

		s.AddActivity("release-inventory", compAct)
		s.AddActivity("refund-payment", compAct)

		// Pivot reached: transaction is now final.
		s.Commit()
		require.True(t, s.IsCommitted())

		// Adding steps after Commit is ignored.
		s.AddActivity("post-pivot-ignored", compAct)

		// Post-pivot non-critical error (e.g. email failure) must NOT trigger rollback.
		return errors.New("send receipt email failed")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.False(t, compensated, "committed Saga must not run compensations on post-pivot error")
	require.Equal(t, saga.StatusCommitted, snap.Status)
	require.Equal(t, 2, snap.TotalSteps)
	require.Equal(t, 2, snap.CommittedSteps)
	require.Equal(t, 0, snap.PendingSteps)
}

func TestSaga_CompensationTimeout(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var capturedErr error
	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithCompensationTimeout(5 * time.Second))
		defer func() {
			err = s.CompensateOnError(ctx, err)
			capturedErr = err
		}()

		// Slow compensation step that sleeps longer than WithCompensationTimeout.
		s.AddFunc("slow-cleanup", func(cCtx workflow.Context) error {
			return workflow.Sleep(cCtx, time.Hour)
		})

		return errors.New("trigger timeout rollback")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.True(t, errors.Is(capturedErr, saga.ErrCompensationTimeout), "expected ErrCompensationTimeout, got: %v", capturedErr)
}

func TestSaga_Intervention_SequentialRetryAndSkip(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var step2Attempts int32
	var step1Ran bool

	compAct := func(ctx context.Context, name string) error {
		switch name {
		case "step-2":
			if atomic.AddInt32(&step2Attempts, 1) == 1 {
				return temporal.NewNonRetryableApplicationError("gateway down", "GATEWAY", nil)
			}
			return nil
		case "step-3":
			return temporal.NewNonRetryableApplicationError("card expired", "EXPIRED", nil)
		case "step-1":
			step1Ran = true
			return nil
		}
		return nil
	}
	env.RegisterActivity(compAct)

	const sigName = "saga_intervention"

	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(saga.WithInterventionSignal(sigName))
		if qErr := s.RegisterQueryHandler(ctx, "saga_status"); qErr != nil {
			return qErr
		}
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("step-1", compAct, "step-1")
		s.AddActivity("step-2", compAct, "step-2")
		s.AddActivity("step-3", compAct, "step-3")

		return errors.New("checkout failed")
	}
	env.RegisterWorkflow(wf)

	var waitingStatus saga.Status

	// 1. step-3 fails first -> query confirms AWAITING_INTERVENTION, then operator sends SKIP.
	env.RegisterDelayedCallback(func() {
		val, err := env.QueryWorkflow("saga_status")
		if err == nil {
			var snap saga.Snapshot
			_ = val.Get(&snap)
			waitingStatus = snap.Status
		}
		// Send an invalid action first to prove unknown actions are ignored safely.
		env.SignalWorkflow(sigName, saga.InterventionSignal{Action: "TYPO"})
		env.SignalWorkflow(sigName, saga.InterventionSignal{
			Action: saga.InterventionSkip,
			Reason: "resolved manually by finance",
		})
	}, time.Second)

	// 2. step-2 fails on attempt 1 -> operator sends RETRY -> succeeds on attempt 2 -> step-1 runs.
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(sigName, saga.InterventionSignal{
			Action: saga.InterventionRetry,
		})
	}, 2*time.Second)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, saga.StatusAwaitingIntervention, waitingStatus)
	require.Equal(t, int32(2), atomic.LoadInt32(&step2Attempts))
	require.True(t, step1Ran)

	val, err := env.QueryWorkflow("saga_status")
	require.NoError(t, err)
	var finalSnap saga.Snapshot
	require.NoError(t, val.Get(&finalSnap))
	require.Equal(t, saga.StatusCompensated, finalSnap.Status)
	require.Equal(t, 2, finalSnap.CompensatedSteps)
	require.Equal(t, 1, finalSnap.SkippedSteps)
}

func TestSaga_Intervention_ParallelRetryAndAbort(t *testing.T) {
	t.Run("retry recovers failed step in parallel batch", func(t *testing.T) {
		var ts testsuite.WorkflowTestSuite
		env := ts.NewTestWorkflowEnvironment()

		var flakyAttempts int32
		compAct := func(ctx context.Context, name string) error {
			if name == "flaky" && atomic.AddInt32(&flakyAttempts, 1) == 1 {
				return temporal.NewNonRetryableApplicationError("transient", "ERR", nil)
			}
			return nil
		}
		env.RegisterActivity(compAct)

		const sigName = "parallel_intervention"
		wf := func(ctx workflow.Context) (err error) {
			ctx = workflow.WithActivityOptions(ctx, baseAO())
			s := saga.New(
				saga.WithParallel(true),
				saga.WithInterventionSignal(sigName),
			)
			defer func() { err = s.CompensateOnError(ctx, err) }()

			s.AddActivity("ok-1", compAct, "ok-1")
			s.AddActivity("flaky", compAct, "flaky")
			s.AddActivity("ok-2", compAct, "ok-2")

			return errors.New("fail")
		}
		env.RegisterWorkflow(wf)

		env.RegisterDelayedCallback(func() {
			env.SignalWorkflow(sigName, saga.InterventionSignal{Action: saga.InterventionRetry})
		}, time.Second)

		env.ExecuteWorkflow(wf)
		require.True(t, env.IsWorkflowCompleted())
		require.Error(t, env.GetWorkflowError())
		require.Equal(t, int32(2), atomic.LoadInt32(&flakyAttempts))
	})

	t.Run("abort returns CompensationError", func(t *testing.T) {
		var ts testsuite.WorkflowTestSuite
		env := ts.NewTestWorkflowEnvironment()

		compAct := func(ctx context.Context, name string) error {
			if name == "bad" {
				return temporal.NewNonRetryableApplicationError("permanent", "PERM", nil)
			}
			return nil
		}
		env.RegisterActivity(compAct)

		const sigName = "parallel_abort"
		var capturedErr error
		wf := func(ctx workflow.Context) (err error) {
			ctx = workflow.WithActivityOptions(ctx, baseAO())
			s := saga.New(
				saga.WithParallel(true),
				saga.WithInterventionSignal(sigName),
			)
			defer func() {
				err = s.CompensateOnError(ctx, err)
				capturedErr = err
			}()

			s.AddActivity("ok", compAct, "ok")
			s.AddActivity("bad", compAct, "bad")
			return errors.New("fail")
		}
		env.RegisterWorkflow(wf)

		env.RegisterDelayedCallback(func() {
			env.SignalWorkflow(sigName, saga.InterventionSignal{Action: saga.InterventionAbort})
		}, time.Second)

		env.ExecuteWorkflow(wf)
		require.True(t, env.IsWorkflowCompleted())
		var compErr *saga.CompensationError
		require.True(t, errors.As(capturedErr, &compErr))
		require.Len(t, compErr.StepErrors, 1)
		require.Equal(t, "bad", compErr.StepErrors[0].Name)
	})
}

type refundPayload struct {
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
}

func TestSaga_ExportAndRestore_ContinueAsNew(t *testing.T) {
	t.Run("export fails fast on non-serializable closure", func(t *testing.T) {
		s := saga.New()
		s.AddFunc("custom-closure", func(ctx workflow.Context) error { return nil })
		_, err := s.Export()
		require.ErrorIs(t, err, saga.ErrNonSerializableStep)
	})

	t.Run("named steps and checkpoints survive JSON round-trip and restore", func(t *testing.T) {
		var ts testsuite.WorkflowTestSuite
		env := ts.NewTestWorkflowEnvironment()

		var refunded []refundPayload
		var released []string

		refundAct := func(ctx context.Context, p refundPayload) error {
			refunded = append(refunded, p)
			return nil
		}
		releaseAct := func(ctx context.Context, id string) error {
			released = append(released, id)
			return nil
		}
		env.RegisterActivityWithOptions(refundAct, activity.RegisterOptions{Name: "RefundPayment"})
		env.RegisterActivityWithOptions(releaseAct, activity.RegisterOptions{Name: "ReleaseInventory"})

		// Simulate Run 1: register named compensations + checkpoint, then Export() to JSON
		// (mirroring Temporal ContinueAsNew payload serialization).
		run1Saga := saga.New()
		run1Saga.AddNamedActivity("release-inv", "ReleaseInventory", "res-99")
		run1Saga.Checkpoint("after-inv")
		run1Saga.AddNamedActivity("refund-pay", "RefundPayment", refundPayload{
			PaymentID: "pay-99",
			Amount:    50000,
		})

		exported, err := run1Saga.Export()
		require.NoError(t, err)
		require.Len(t, exported.Steps, 2)

		raw, err := json.Marshal(exported)
		require.NoError(t, err)

		var carried saga.SerializedState
		require.NoError(t, json.Unmarshal(raw, &carried))

		// Simulate Run 2: Restore into a brand-new Saga and trigger partial + full rollback.
		wfRun2 := func(ctx workflow.Context, state saga.SerializedState) error {
			ctx = workflow.WithActivityOptions(ctx, baseAO())
			s := saga.New()
			if err := s.Restore(state); err != nil {
				return err
			}

			// Partial rollback to restored checkpoint -> runs RefundPayment only.
			if err := s.CompensateTo(ctx, "after-inv"); err != nil {
				return err
			}
			// Full rollback -> runs ReleaseInventory only.
			return s.Compensate(ctx)
		}
		env.RegisterWorkflow(wfRun2)

		env.ExecuteWorkflow(wfRun2, carried)
		require.True(t, env.IsWorkflowCompleted())
		require.NoError(t, env.GetWorkflowError())
		require.Equal(t, []refundPayload{{PaymentID: "pay-99", Amount: 50000}}, refunded)
		require.Equal(t, []string{"res-99"}, released)
	})
}

func TestSaga_LocalActivityAndChildWorkflow(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	var order []string

	localCleanup := func(ctx context.Context, key string) error {
		order = append(order, "local:"+key)
		return nil
	}
	childCleanup := func(ctx workflow.Context, resource string) error {
		order = append(order, "child:"+resource)
		return nil
	}

	env.RegisterActivity(localCleanup)
	env.RegisterWorkflow(childCleanup)

	parentWF := func(ctx workflow.Context) (err error) {
		s := saga.New(
			saga.WithLocalActivityOptions(workflow.LocalActivityOptions{
				StartToCloseTimeout: 5 * time.Second,
			}),
			saga.WithChildWorkflowOptions(workflow.ChildWorkflowOptions{
				WorkflowExecutionTimeout: 10 * time.Second,
			}),
		)
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddLocalActivity("clear-cache", localCleanup, "user-1")
		s.AddChildWorkflow("teardown-vm", childCleanup, "vm-42")

		return errors.New("provisioning failed")
	}
	env.RegisterWorkflow(parentWF)

	env.ExecuteWorkflow(parentWF)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{"child:vm-42", "local:user-1"}, order)
}

func TestSaga_HooksAndMetrics(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	compAct := func(ctx context.Context, name string) error {
		if name == "step-2" {
			return temporal.NewNonRetryableApplicationError("fail-2", "ERR", nil)
		}
		return nil
	}
	env.RegisterActivity(compAct)

	var events []string
	wf := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New(
			saga.WithContinueOnError(true),
			saga.WithMetrics(true),
			saga.WithHooks(saga.Hooks{
				OnCompensateStart: func(ctx workflow.Context, snap saga.Snapshot) {
					events = append(events, "start")
				},
				OnStepStart: func(ctx workflow.Context, stepName string) {
					events = append(events, "step-start:"+stepName)
				},
				OnStepSuccess: func(ctx workflow.Context, stepName string) {
					events = append(events, "step-ok:"+stepName)
				},
				OnStepFailed: func(ctx workflow.Context, stepName string, err error) {
					events = append(events, "step-fail:"+stepName)
				},
				OnCompensateComplete: func(ctx workflow.Context, snap saga.Snapshot, err error) {
					events = append(events, "complete:"+string(snap.Status))
				},
			}),
		)
		defer func() { err = s.CompensateOnError(ctx, err) }()

		s.AddActivity("step-1", compAct, "step-1")
		s.AddActivity("step-2", compAct, "step-2")
		return errors.New("trigger")
	}
	env.RegisterWorkflow(wf)

	env.ExecuteWorkflow(wf)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	require.Equal(t, []string{
		"start",
		"step-start:step-2",
		"step-fail:step-2",
		"step-start:step-1",
		"step-ok:step-1",
		"complete:COMPENSATION_FAILED",
	}, events)
}
