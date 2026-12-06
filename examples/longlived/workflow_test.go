package longlived_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/examples/longlived"
	"github.com/tsanydzul/temporal-saga/saga"
)

func TestPreorderWorkflow_ContinueAsNewAndInterventionRecovery(t *testing.T) {
	// --- Run 1: Stage 0 reserves allocation & deposit, then ContinueAsNew ---
	var ts testsuite.WorkflowTestSuite
	env1 := ts.NewTestWorkflowEnvironment()
	acts := &longlived.Activities{}

	env1.RegisterWorkflow(longlived.PreorderWorkflow)
	env1.RegisterActivityWithOptions(acts.ReserveAllocation, activity.RegisterOptions{Name: "ReserveAllocation"})
	env1.RegisterActivityWithOptions(acts.AuthorizeDeposit, activity.RegisterOptions{Name: "AuthorizeDeposit"})

	env1.ExecuteWorkflow(longlived.PreorderWorkflow, longlived.PreorderInput{
		OrderID: "pre-101",
		Stage:   0,
	})
	require.True(t, env1.IsWorkflowCompleted())
	var canErr *workflow.ContinueAsNewError
	require.True(t, errors.As(env1.GetWorkflowError(), &canErr))

	// Decode the exact Stage 1 input (including exported Saga state) produced by Run 1.
	var nextIn longlived.PreorderInput
	require.NoError(t, converter.GetDefaultDataConverter().FromPayloads(canErr.Input, &nextIn))
	require.Equal(t, 1, nextIn.Stage)
	require.Len(t, nextIn.SagaState.Steps, 2)

	// --- Run 2: FinalizeFulfillment fails; RefundDeposit fails first, then recovers on RETRY signal ---
	env2 := ts.NewTestWorkflowEnvironment()
	env2.RegisterWorkflow(longlived.PreorderWorkflow)

	var refundAttempts int32
	var releaseCalled bool

	env2.RegisterActivityWithOptions(func(ctx context.Context, orderID string) error {
		return temporal.NewNonRetryableApplicationError("warehouse closed", "CLOSED", nil)
	}, activity.RegisterOptions{Name: "FinalizeFulfillment"})

	env2.RegisterActivityWithOptions(func(ctx context.Context, depositID string) error {
		if atomic.AddInt32(&refundAttempts, 1) == 1 {
			return temporal.NewNonRetryableApplicationError("bank timeout", "BANK_ERR", nil)
		}
		return nil
	}, activity.RegisterOptions{Name: "RefundDeposit"})

	env2.RegisterActivityWithOptions(func(ctx context.Context, allocID string) error {
		releaseCalled = true
		return nil
	}, activity.RegisterOptions{Name: "ReleaseAllocation"})

	// Operator sends RETRY after fixing the bank issue.
	env2.RegisterDelayedCallback(func() {
		env2.SignalWorkflow(longlived.SignalIntervention, saga.InterventionSignal{
			Action: saga.InterventionRetry,
			Reason: "bank gateway restored",
		})
	}, time.Second)

	env2.ExecuteWorkflow(longlived.PreorderWorkflow, nextIn)
	require.True(t, env2.IsWorkflowCompleted())
	require.Error(t, env2.GetWorkflowError())
	require.Equal(t, int32(2), atomic.LoadInt32(&refundAttempts))
	require.True(t, releaseCalled)
}
