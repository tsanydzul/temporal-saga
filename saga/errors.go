package saga

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrCheckpointNotFound is returned when CompensateTo is called with a
	// checkpoint name that was never registered.
	ErrCheckpointNotFound = errors.New("saga: checkpoint not found")

	// ErrNonSerializableStep is returned by Export when one or more pending
	// compensation steps were registered using a closure or function pointer
	// instead of a named Temporal activity or child workflow.
	ErrNonSerializableStep = errors.New("saga: step is not serializable for export")

	// ErrCompensationTimeout is returned when compensation exceeds the duration
	// configured via WithCompensationTimeout.
	ErrCompensationTimeout = errors.New("saga: compensation timed out")
)

// StepError represents a failure encountered while executing a single
// compensation step.
type StepError struct {
	Name string
	Err  error
}

func (e StepError) Error() string {
	return fmt.Sprintf("compensation step %q failed: %v", e.Name, e.Err)
}

func (e StepError) Unwrap() error {
	return e.Err
}

// CompensationError aggregates the triggering workflow error (if any) and all
// compensation step errors. It implements Unwrap() []error so standard
// errors.Is and errors.As work against both the original workflow error and
// any individual compensation failure.
type CompensationError struct {
	// WorkflowErr is the original workflow error that triggered compensation,
	// when invoked via CompensateOnError. It may be nil if Compensate or
	// CompensateTo was called directly.
	WorkflowErr error

	// StepErrors contains all compensation step failures in deterministic order.
	StepErrors []StepError
}

func (e *CompensationError) Error() string {
	var b strings.Builder
	if e.WorkflowErr != nil {
		fmt.Fprintf(&b, "workflow failed (%v); ", e.WorkflowErr)
	}
	if len(e.StepErrors) == 1 {
		b.WriteString(e.StepErrors[0].Error())
		return b.String()
	}
	fmt.Fprintf(&b, "%d compensation steps failed:", len(e.StepErrors))
	for _, se := range e.StepErrors {
		fmt.Fprintf(&b, " [%s: %v]", se.Name, se.Err)
	}
	return b.String()
}

// Unwrap returns the underlying workflow error (if non-nil) followed by each
// compensation step error, enabling errors.Is and errors.As matching.
func (e *CompensationError) Unwrap() []error {
	errs := make([]error, 0, len(e.StepErrors)+1)
	if e.WorkflowErr != nil {
		errs = append(errs, e.WorkflowErr)
	}
	for _, se := range e.StepErrors {
		errs = append(errs, se)
	}
	return errs
}
