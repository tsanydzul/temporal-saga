# temporal-saga

[![CI](https://github.com/tsanydzul/temporal-saga/actions/workflows/ci.yml/badge.svg)](https://github.com/tsanydzul/temporal-saga/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/tsanydzul/temporal-saga/saga.svg)](https://pkg.go.dev/github.com/tsanydzul/temporal-saga/saga)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A deterministic, production-ready **Saga (compensating transaction)** library for the [Temporal Go SDK](https://github.com/temporalio/sdk-go), designed specifically for **long-lived transactions**.

---

## Why `temporal-saga`?

Temporal's Java SDK includes `io.temporal.workflow.Saga`, while the Go SDK leaves Saga orchestration to manual `defer` blocks. In production long-lived workflows, manual `defer` breaks down fast (e.g., forgetting `NewDisconnectedContext` on workflow cancel, accidentally rolling back on `ContinueAsNew`, or leaving half-rolled-back state when a compensation fails).

| Capability | Manual `defer` in Go | Java `io.temporal.workflow.Saga` | `temporal-saga` |
|---|:---:|:---:|:---:|
| Sequential (LIFO) rollback | Manual boilerplate | Built-in | Built-in |
| Parallel rollback + `MaxConcurrency` | Hard to write safely | Parallel only (unbounded) | Built-in (bounded) |
| Workflow cancellation safety (`DisconnectedContext`) | Easy to forget | Manual (`DetachedCancellationScope`) | Automatic by default |
| `ContinueAsNewError` guard | Easy to break | N/A | Automatic |
| Carry rollback stack across `ContinueAsNew` | Not supported | Not supported | `Export()` / `Restore()` |
| Pivot transaction (point of no return) | Manual flags | Not supported | `s.Commit()` |
| Human-in-the-Loop recovery (`RETRY` / `SKIP` / `ABORT`) | Not supported | Not supported | `WithInterventionSignal` |
| Partial rollback checkpoints | Not supported | Not supported | `Checkpoint` / `CompensateTo` |
| Live Temporal UI inspection (`Query`) | Manual | Not supported | `RegisterQueryHandler` |

---

## How It Works

### 1. Normal Flow vs. Automatic LIFO Rollback

`s.AddActivity(...)` does **not** run the compensation immediately—it pushes it onto the Saga stack. When the workflow returns a non-nil error (other than `ContinueAsNewError`), `defer` invokes `CompensateOnError` and rolls back registered steps in reverse order:

```mermaid
sequenceDiagram
    participant WF as OrderWorkflow
    participant S as Saga Stack
    participant A as Activities

    WF->>A: 1. ReserveInventory()
    A-->>WF: resID
    WF->>S: AddActivity("release-inventory", resID)

    WF->>A: 2. ChargePayment()
    A-->>WF: payID
    WF->>S: AddActivity("refund-payment", payID)

    WF->>A: 3. ShipOrder()
    A--xWF: Error: courier unavailable

    Note over WF,S: defer calls s.CompensateOnError(ctx, err)
    S->>A: Rollback #1: RefundPayment(payID)
    A-->>S: OK
    S->>A: Rollback #2: ReleaseInventory(resID)
    A-->>S: OK
    S-->>WF: Return original error
```

### 2. Saga Lifecycle & Human-in-the-Loop Recovery

For long-lived transactions, a failed compensation doesn't have to leave your system half-rolled-back. With `WithInterventionSignal`, the Saga pauses durably in `AWAITING_INTERVENTION` until an operator sends a Temporal Signal:

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: saga.New()
    ACTIVE --> COMMITTED: s.Commit() (Pivot reached)
    COMMITTED --> [*]: Post-pivot errors do NOT roll back

    ACTIVE --> COMPENSATING: Compensate / CompensateOnError
    COMPENSATING --> COMPENSATED: All steps succeed
    COMPENSATING --> AWAITING_INTERVENTION: Step fails (InterventionSignal set)
    COMPENSATING --> COMPENSATION_FAILED: Step fails (no InterventionSignal)

    AWAITING_INTERVENTION --> COMPENSATING: Signal(RETRY) or Signal(SKIP)
    AWAITING_INTERVENTION --> COMPENSATION_FAILED: Signal(ABORT) or Timeout
```

### 3. Surviving `Continue-As-New`

Multi-week workflows must call `ContinueAsNew` to avoid history bloat. Register named compensations, export pending state before `ContinueAsNew`, and restore it in the next run:

```mermaid
flowchart LR
    subgraph Run1["Workflow Run #1"]
        R1A["ReserveAllocation"] --> R1B["AddNamedActivity(ReleaseAllocation)"]
        R1B --> R1C["AuthorizeDeposit"]
        R1C --> R1D["AddNamedActivity(RefundDeposit)"]
        R1D --> R1E["state := s.Export()"]
    end

    R1E -- "ContinueAsNew(state)<br/>(No rollback triggered)" --> R2A

    subgraph Run2["Workflow Run #2"]
        R2A["s.Restore(state)"] --> R2B["FinalizeFulfillment"]
        R2B -- "Success" --> R2C["s.Commit()"]
        R2B -- "Failure" --> R2D["Rolls back RefundDeposit<br/>then ReleaseAllocation"]
    end
```

---

## Installation

```bash
go get github.com/tsanydzul/temporal-saga
```

---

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
		saga.WithCompensationTimeout(5*time.Minute),
		saga.WithActivityOptions(workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				MaximumAttempts: 10,
			},
		}),
	)

	// Optional: inspect live Saga state from Temporal Web UI / CLI
	_ = s.RegisterQueryHandler(ctx, "saga_status")

	// Automatically rolls back in LIFO order on error
	// (automatically skips ContinueAsNewError and post-Commit errors)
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

	// Pivot transaction: if ShipOrder fails, RefundPayment -> ReleaseInventory run automatically.
	if err = workflow.ExecuteActivity(ctx, ShipOrder, req).Get(ctx, nil); err != nil {
		return err
	}

	// Point of no return: email failure below will NOT trigger a refund.
	s.Commit()
	return workflow.ExecuteActivity(ctx, SendReceiptEmail, req).Get(ctx, nil)
}
```

---

## Feature Guides

### Human-in-the-Loop Compensation Recovery

```go
s := saga.New(
	saga.WithInterventionSignal("saga_intervention"),
	saga.WithHooks(saga.Hooks{
		OnInterventionWait: func(ctx workflow.Context, failedSteps []string) {
			// Send Slack/PagerDuty alert or update Temporal Search Attributes
		},
	}),
)
```

Resume a paused workflow from the Temporal CLI or admin dashboard:

```bash
temporal workflow signal \
  --workflow-id order-123 \
  --name saga_intervention \
  --input '{"action":"RETRY","reason":"payment gateway restored"}'
# Supported actions: "RETRY" | "SKIP" | "ABORT"
```

### Surviving `Continue-As-New`

```go
// Run 1: register serializable named compensations, then export
s.AddNamedActivity("refund-deposit", "RefundDeposit", depositID)
exported, err := s.Export()
if err != nil {
	return err
}
return workflow.NewContinueAsNewError(ctx, PreorderWorkflow, NextInput{SagaState: exported})

// Run 2: restore at the start of the new run
s := saga.New()
if err := s.Restore(in.SagaState); err != nil {
	return err
}
```

### Parallel Rollback with Concurrency Cap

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
	// Rolls back only steps added after "inventory-reserved"
	if compErr := s.CompensateTo(ctx, "inventory-reserved"); compErr != nil {
		return compErr
	}
}
```

### All Temporal Primitives

```go
s.AddActivity("refund", RefundPayment, payID)                  // Regular Activity
s.AddNamedActivity("refund", "RefundPayment", payID)           // Serializable Named Activity
s.AddLocalActivity("clear-cache", ClearCache, userID)          // Local Activity
s.AddChildWorkflow("teardown-vm", TeardownVMWorkflow, vmID)    // Child Workflow
s.AddFunc("custom-rollback", func(ctx workflow.Context) error { // Arbitrary workflow logic
	return nil
})
```

### Inspecting Structured Errors

```go
var compErr *saga.CompensationError
if errors.As(err, &compErr) {
	// compErr.WorkflowErr is the original error that triggered rollback
	// compErr.StepErrors lists each failed compensation step by name
}
```

---

## Project Layout

```text
├── saga/
│   ├── doc.go            # Package overview & GoDoc
│   ├── options.go        # Functional options, step options, and lifecycle Hooks
│   ├── errors.go         # CompensationError, StepError, and sentinel errors
│   ├── status.go         # Snapshot types and Temporal Query handler
│   ├── intervention.go   # Durable Signal-based Human-in-the-Loop recovery
│   ├── state.go          # ContinueAsNew Export/Restore serialization & metrics helper
│   ├── saga.go           # Core Saga engine (sequential, parallel, timeout, commit)
│   ├── saga_test.go      # WorkflowTestSuite unit tests
│   ├── replay_test.go    # WorkflowReplayer determinism tests against JSON histories
│   └── testdata/         # Recorded Temporal workflow event histories for replay CI
└── examples/
    ├── order/            # E-commerce checkout Saga example
    └── longlived/        # Multi-run ContinueAsNew + Pivot + Intervention example
```

## Development

```bash
make test   # go test -v -race ./...
make vet    # go vet ./...
make cover  # test coverage breakdown
make lint   # Temporal workflowcheck determinism linter
```

## License

MIT
