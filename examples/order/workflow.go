package order

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/saga"
)

// OrderRequest represents an e-commerce checkout request.
type OrderRequest struct {
	OrderID string
	ItemID  string
	Amount  int64
}

// Activities holds the forward and compensating activities for an order.
type Activities struct{}

func (a *Activities) ReserveInventory(ctx context.Context, req OrderRequest) (string, error) {
	return fmt.Sprintf("res-%s", req.OrderID), nil
}

func (a *Activities) ReleaseInventory(ctx context.Context, reservationID string) error {
	return nil
}

func (a *Activities) ChargePayment(ctx context.Context, req OrderRequest) (string, error) {
	return fmt.Sprintf("pay-%s", req.OrderID), nil
}

func (a *Activities) RefundPayment(ctx context.Context, paymentID string) error {
	return nil
}

func (a *Activities) ShipOrder(ctx context.Context, req OrderRequest) error {
	return nil
}

// OrderWorkflow demonstrates a complete multi-step checkout Saga with
// automatic LIFO rollback, cancellation safety, and live Query observability.
func OrderWorkflow(ctx workflow.Context, req OrderRequest) (err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 3,
		},
	})

	s := saga.New(
		saga.WithParallel(false),
		saga.WithContinueOnError(true),
		saga.WithDisconnectedContext(true),
		saga.WithActivityOptions(workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts: 10,
			},
		}),
	)

	// Expose live Saga progress to Temporal Web UI / CLI via Query.
	_ = s.RegisterQueryHandler(ctx, "saga_status")

	// Automatically run registered compensations in LIFO order if err != nil.
	defer func() {
		err = s.CompensateOnError(ctx, err)
	}()

	var acts *Activities

	// Step 1: Reserve inventory
	var reservationID string
	if err = workflow.ExecuteActivity(ctx, acts.ReserveInventory, req).Get(ctx, &reservationID); err != nil {
		return err
	}
	s.AddActivity("release-inventory", acts.ReleaseInventory, reservationID)

	// Step 2: Charge payment
	var paymentID string
	if err = workflow.ExecuteActivity(ctx, acts.ChargePayment, req).Get(ctx, &paymentID); err != nil {
		return err
	}
	s.AddActivity("refund-payment", acts.RefundPayment, paymentID)

	// Step 3: Ship order (if this fails, RefundPayment -> ReleaseInventory run automatically)
	if err = workflow.ExecuteActivity(ctx, acts.ShipOrder, req).Get(ctx, nil); err != nil {
		return err
	}

	return nil
}
