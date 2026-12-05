# temporal-saga

[![CI](https://github.com/tsanydzul/temporal-saga/actions/workflows/ci.yml/badge.svg)](https://github.com/tsanydzul/temporal-saga/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/tsanydzul/temporal-saga/saga.svg)](https://pkg.go.dev/github.com/tsanydzul/temporal-saga/saga)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A deterministic, production-ready **Saga (compensating transaction)** library for the [Temporal Go SDK](https://github.com/temporalio/sdk-go).

While Temporal's Java SDK ships with a built-in `io.temporal.workflow.Saga`, the Go SDK leaves Saga orchestration to manual `defer` blocks. `temporal-saga` brings an idiomatic Go API that eliminates boilerplate and fixes the most common production pitfalls.

## Features

- **Idiomatic Go + Explicit API**: Use `defer func() { err = s.CompensateOnError(ctx, err) }()` or call `s.Compensate(ctx)` directly.
- **Cancellation-Safe by Default**: Automatically runs compensations inside `workflow.NewDisconnectedContext(ctx)` so rollbacks still execute when a workflow is cancelled.
- **Sequential (LIFO) & Parallel Execution**: Support sequential reverse-order rollbacks or concurrent rollbacks with optional `WithMaxConcurrency(n)` throttling (100% Temporal-deterministic using `workflow.Go` and `workflow.Channel`).
- **Continue-on-Error & Structured Errors**: Returns `*saga.CompensationError` compatible with `errors.Is` and `errors.As` for both the original workflow error and every failed compensation step.
- **Per-Saga & Per-Step `ActivityOptions`**: Configure dedicated timeouts and retry policies for compensations without mutating forward activity options.
- **Checkpoints (Partial Rollback)**: Save named checkpoints with `s.Checkpoint("name")` and roll back only subsequent steps via `s.CompensateTo(ctx, "name")`.
- **Built-in Temporal UI Observability**: Call `s.RegisterQueryHandler(ctx, "saga_status")` to inspect live step statuses, errors, and timestamps directly from the Temporal Web UI or CLI.
- **Idempotent**: Already-compensated steps are tracked and skipped if `Compensate` is invoked more than once.

## Installation

```bash
go get github.com/tsanydzul/temporal-saga
```

## Quick Start

```go
package order

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/tsanydzul/temporal-saga/saga"
)

func OrderWorkflow(ctx workflow.Context, req OrderRequest) (err error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
	})

	s := saga.New(
		saga.WithContinueOnError(true),
		saga.WithDisconnectedContext(true),
		saga.WithActivityOptions(workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts: 10,
			},
		}),
	)

	// Optional: expose live Saga state to Temporal Web UI / CLI
	_ = s.RegisterQueryHandler(ctx, "saga_status")

	// Automatically run registered compensations in LIFO order if err != nil
	defer func() {
		err = s.CompensateOnError(ctx, err)
	}()

	var resID string
	if err = workflow.ExecuteActivity(ctx, ReserveInventory, req).Get(ctx, &resID); err != nil {
		return err
	}
	s.AddActivity("release-inventory", ReleaseInventory, resID)

	var paymentID string
	if err = workflow.ExecuteActivity(ctx, ChargePayment, req).Get(ctx, &paymentID); err != nil {
		return err
	}
	s.AddActivity("refund-payment", RefundPayment, paymentID)

	// If ShipOrder fails, RefundPayment -> ReleaseInventory run automatically.
	return workflow.ExecuteActivity(ctx, ShipOrder, req).Get(ctx, nil)
}
```

## Advanced Usage

### Parallel Compensation with Concurrency Limit

```go
s := saga.New(
	saga.WithMaxConcurrency(3), // runs up to 3 compensations concurrently
)
```

### Partial Rollback with Checkpoints

```go
s.AddActivity("reserve-inventory", ReleaseInventory, resID)
s.Checkpoint("inventory-reserved")

s.AddActivity("reserve-carrier-a", CancelCarrierA, bookingID)
if err := confirmCarrierA(ctx); err != nil {
	// Only rolls back steps after "inventory-reserved"; inventory stays reserved
	// so we can try Carrier B instead.
	if compErr := s.CompensateTo(ctx, "inventory-reserved"); compErr != nil {
		return compErr
	}
}
```

### Inspecting Compensation Errors

```go
var compErr *saga.CompensationError
if errors.As(err, &compErr) {
	// compErr.WorkflowErr is the original triggering error
	// compErr.StepErrors lists each failed compensation step by name
}
```

## Running Tests

```bash
go test -v -race ./...
```

## License

MIT
