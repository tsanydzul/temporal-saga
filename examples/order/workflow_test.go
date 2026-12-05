package order_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"

	"github.com/tsanydzul/temporal-saga/saga"
	"github.com/tsanydzul/temporal-saga/examples/order"
)

func TestOrderWorkflow_CompensatesWhenShippingFails(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()

	acts := &order.Activities{}
	env.RegisterActivity(acts)
	env.RegisterWorkflow(order.OrderWorkflow)

	req := order.OrderRequest{
		OrderID: "ord-42",
		ItemID:  "sku-1",
		Amount:  150000,
	}

	env.OnActivity(acts.ReserveInventory, mock.Anything, req).Return("res-ord-42", nil).Once()
	env.OnActivity(acts.ChargePayment, mock.Anything, req).Return("pay-ord-42", nil).Once()
	env.OnActivity(acts.ShipOrder, mock.Anything, req).Return(errors.New("courier unavailable")).Times(3)
	env.OnActivity(acts.RefundPayment, mock.Anything, "pay-ord-42").Return(nil).Once()
	env.OnActivity(acts.ReleaseInventory, mock.Anything, "res-ord-42").Return(nil).Once()

	env.ExecuteWorkflow(order.OrderWorkflow, req)
	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
	env.AssertExpectations(t)

	// Verify live query snapshot reflects full compensation.
	val, err := env.QueryWorkflow("saga_status")
	require.NoError(t, err)

	var snap saga.Snapshot
	require.NoError(t, val.Get(&snap))
	require.Equal(t, saga.StatusCompensated, snap.Status)
	require.Equal(t, 2, snap.CompensatedSteps)
}
