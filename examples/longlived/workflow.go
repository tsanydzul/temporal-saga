package longlived

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/saga"
)

const (
	SignalIntervention = "saga_intervention"
	QuerySagaStatus    = "saga_status"
)

// PreorderInput is carried across ContinueAsNew runs for a multi-week preorder
// transaction without losing registered compensations.
type PreorderInput struct {
	OrderID       string
	Stage         int
	ReservationID string
	PaymentID     string
	SagaState     saga.SerializedState
}

// Activities defines the named activities for a long-lived preorder workflow.
type Activities struct{}

func (a *Activities) ReserveAllocation(ctx context.Context, orderID string) (string, error) {
	return fmt.Sprintf("alloc-%s", orderID), nil
}

func (a *Activities) ReleaseAllocation(ctx context.Context, allocationID string) error {
	return nil
}

func (a *Activities) AuthorizeDeposit(ctx context.Context, orderID string) (string, error) {
	return fmt.Sprintf("dep-%s", orderID), nil
}

func (a *Activities) RefundDeposit(ctx context.Context, depositID string) error {
	return nil
}

func (a *Activities) FinalizeFulfillment(ctx context.Context, orderID string) error {
	return nil
}

func (a *Activities) SendReceiptEmail(ctx context.Context, orderID string) error {
	return nil
}

// PreorderWorkflow demonstrates Temporal-native long-lived Saga features:
//   - Stage 0 -> 1: Registers named compensations, exports Saga state, and calls ContinueAsNew.
//   - Stage 1: Restores the Saga state, runs the pivot transaction (FinalizeFulfillment),
//     and calls s.Commit() so post-pivot email failures never roll back a finalized order.
//   - If FinalizeFulfillment fails and RefundDeposit fails, pauses for human intervention
//     via SignalIntervention (RETRY / SKIP / ABORT).
func PreorderWorkflow(ctx workflow.Context, in PreorderInput) (err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	})

	s := saga.New(
		saga.WithDisconnectedContext(true),
		saga.WithInterventionSignal(SignalIntervention),
		saga.WithMetrics(true),
	)
	_ = s.RegisterQueryHandler(ctx, QuerySagaStatus)

	// Restore any pending compensations carried over from an earlier ContinueAsNew run.
	if len(in.SagaState.Steps) > 0 {
		if err = s.Restore(in.SagaState); err != nil {
			return err
		}
	}

	// ContinueAsNewError and post-Commit() errors will NOT trigger compensations.
	defer func() {
		err = s.CompensateOnError(ctx, err)
	}()

	if in.Stage == 0 {
		var allocID string
		if err = workflow.ExecuteActivity(ctx, "ReserveAllocation", in.OrderID).Get(ctx, &allocID); err != nil {
			return err
		}
		s.AddNamedActivity("release-allocation", "ReleaseAllocation", allocID)

		var depositID string
		if err = workflow.ExecuteActivity(ctx, "AuthorizeDeposit", in.OrderID).Get(ctx, &depositID); err != nil {
			return err
		}
		s.AddNamedActivity("refund-deposit", "RefundDeposit", depositID)

		// Export pending Saga stack before handing off to a new run via ContinueAsNew.
		exported, expErr := s.Export()
		if expErr != nil {
			return expErr
		}

		next := in
		next.Stage = 1
		next.ReservationID = allocID
		next.PaymentID = depositID
		next.SagaState = exported
		return workflow.NewContinueAsNewError(ctx, PreorderWorkflow, next)
	}

	// Stage 1 (Pivot Transaction): once fulfilled, we commit the Saga.
	if err = workflow.ExecuteActivity(ctx, "FinalizeFulfillment", in.OrderID).Get(ctx, nil); err != nil {
		return err
	}
	s.Commit()

	// Post-pivot notification: even if this fails, the finalized preorder will NOT be rolled back.
	return workflow.ExecuteActivity(ctx, "SendReceiptEmail", in.OrderID).Get(ctx, nil)
}
