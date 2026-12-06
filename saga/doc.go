// Package saga provides a deterministic, production-ready Saga (compensating
// transaction) orchestrator for the Temporal Go SDK.
//
// It brings an idiomatic Go counterpart to Java's io.temporal.workflow.Saga
// and extends it with capabilities built specifically for Temporal long-lived
// transactions:
//
//   - Cancellation safety via workflow.NewDisconnectedContext + global compensation timeout
//   - ContinueAsNew safety (never rolls back on ContinueAsNewError) + Export/Restore state
//   - Pivot transactions via Commit() (point-of-no-return)
//   - Durable Human-in-the-Loop compensation recovery via Temporal Signals (RETRY / SKIP / ABORT)
//   - Sequential LIFO and bounded parallel execution (WithMaxConcurrency)
//   - Checkpoints for partial rollbacks (Checkpoint / CompensateTo)
//   - First-class Activity, LocalActivity, ChildWorkflow, and custom Func compensations
//   - Structured error aggregation, lifecycle hooks, metrics, and live Query observability
package saga
