package saga_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/saga"
)

func ReplaySequentialSagaWorkflow(ctx workflow.Context) (err error) {
	ctx = workflow.WithActivityOptions(ctx, baseAO())
	s := saga.New(
		saga.WithContinueOnError(true),
		saga.WithDisconnectedContext(true),
		saga.WithMetrics(true),
	)
	defer func() {
		err = s.CompensateOnError(ctx, err)
	}()

	if err = workflow.ExecuteActivity(ctx, "ReserveInventory").Get(ctx, nil); err != nil {
		return err
	}
	s.AddNamedActivity("release-inventory", "ReleaseInventory")

	if err = workflow.ExecuteActivity(ctx, "ChargePayment").Get(ctx, nil); err != nil {
		return err
	}
	s.AddNamedActivity("refund-payment", "RefundPayment")

	return workflow.ExecuteActivity(ctx, "ShipOrder").Get(ctx, nil)
}

func ReplayParallelSagaWorkflow(ctx workflow.Context) (err error) {
	ctx = workflow.WithActivityOptions(ctx, baseAO())
	s := saga.New(
		saga.WithMaxConcurrency(2),
		saga.WithDisconnectedContext(true),
		saga.WithMetrics(true),
	)
	defer func() {
		err = s.CompensateOnError(ctx, err)
	}()

	s.AddNamedActivity("release-inventory", "ReleaseInventory")
	s.AddNamedActivity("refund-payment", "RefundPayment")
	s.AddNamedActivity("cancel-loyalty", "CancelLoyalty")

	return errors.New("trigger parallel rollback")
}

func TestReplay_SequentialSaga_Deterministic(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(ReplaySequentialSagaWorkflow)

	err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/sequential_saga_history.json")
	require.NoError(t, err, "sequential Saga workflow must replay deterministically without error")
}

func TestReplay_ParallelBoundedSaga_Deterministic(t *testing.T) {
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(ReplayParallelSagaWorkflow)

	err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/parallel_saga_history.json")
	require.NoError(t, err, "bounded parallel Saga workflow must replay deterministically even with out-of-order completions")
}

func TestReplay_DetectsNonDeterminismOnOrderChange(t *testing.T) {
	// Intentionally register compensations in the wrong order against the recorded
	// sequential history to prove WorkflowReplayer catches command mismatches.
	brokenWF := func(ctx workflow.Context) (err error) {
		ctx = workflow.WithActivityOptions(ctx, baseAO())
		s := saga.New()
		defer func() {
			err = s.CompensateOnError(ctx, err)
		}()

		if err = workflow.ExecuteActivity(ctx, "ReserveInventory").Get(ctx, nil); err != nil {
			return err
		}
		if err = workflow.ExecuteActivity(ctx, "ChargePayment").Get(ctx, nil); err != nil {
			return err
		}
		// Swapped order: ReleaseInventory would fire before RefundPayment, breaking history.
		s.AddNamedActivity("refund-payment", "RefundPayment")
		s.AddNamedActivity("release-inventory", "ReleaseInventory")

		return workflow.ExecuteActivity(ctx, "ShipOrder").Get(ctx, nil)
	}

	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflowWithOptions(brokenWF, workflow.RegisterOptions{
		Name: "ReplaySequentialSagaWorkflow",
	})

	err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, "testdata/sequential_saga_history.json")
	require.Error(t, err, "replayer must fail when Saga compensation order diverges from recorded history")
}
