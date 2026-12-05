// Package saga provides a deterministic, production-ready Saga (compensating
// transaction) orchestrator for the Temporal Go SDK.
//
// It brings an idiomatic Go counterpart to Java's io.temporal.workflow.Saga
// with built-in cancellation safety (via workflow.NewDisconnectedContext),
// sequential LIFO and bounded parallel execution, checkpoints for partial
// rollbacks, structured error aggregation, and live Temporal Query
// observability.
package saga
