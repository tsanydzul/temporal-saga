package saga

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// Status represents the overall lifecycle state of a Saga.
type Status string

const (
	StatusActive               Status = "ACTIVE"
	StatusCommitted            Status = "COMMITTED"
	StatusCompensating         Status = "COMPENSATING"
	StatusAwaitingIntervention Status = "AWAITING_INTERVENTION"
	StatusCompensated          Status = "COMPENSATED"
	StatusCompensationFailed   Status = "COMPENSATION_FAILED"
)

// StepStatus represents the state of an individual registered compensation step.
type StepStatus string

const (
	StepPending      StepStatus = "PENDING"
	StepCommitted    StepStatus = "COMMITTED"
	StepCompensating StepStatus = "COMPENSATING"
	StepCompensated  StepStatus = "COMPENSATED"
	StepFailed       StepStatus = "FAILED"
	StepSkipped      StepStatus = "SKIPPED"
)

// StepRecord is a serializable snapshot of a single compensation step, suitable
// for returning from a Temporal Workflow Query.
type StepRecord struct {
	Name       string     `json:"name"`
	Status     StepStatus `json:"status"`
	Error      string     `json:"error,omitempty"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

// Snapshot is a JSON-serializable view of the Saga's current state.
type Snapshot struct {
	Status           Status       `json:"status"`
	TotalSteps       int          `json:"total_steps"`
	PendingSteps     int          `json:"pending_steps"`
	CommittedSteps   int          `json:"committed_steps"`
	CompensatedSteps int          `json:"compensated_steps"`
	FailedSteps      int          `json:"failed_steps"`
	SkippedSteps     int          `json:"skipped_steps"`
	Steps            []StepRecord `json:"steps"`
	Checkpoints      []string     `json:"checkpoints,omitempty"`
}

// Snapshot returns a deterministic, JSON-serializable copy of the Saga's state.
func (s *Saga) Snapshot() Snapshot {
	snap := Snapshot{
		Status:      s.status,
		TotalSteps:  len(s.steps),
		Steps:       make([]StepRecord, len(s.steps)),
		Checkpoints: make([]string, len(s.checkpointOrder)),
	}
	copy(snap.Checkpoints, s.checkpointOrder)

	for i, st := range s.steps {
		rec := StepRecord{
			Name:   st.name,
			Status: st.status,
			Error:  st.errMsg,
		}
		if st.startedAt != nil {
			t := *st.startedAt
			rec.StartedAt = &t
		}
		if st.finishedAt != nil {
			t := *st.finishedAt
			rec.FinishedAt = &t
		}
		snap.Steps[i] = rec

		switch st.status {
		case StepPending, StepCompensating:
			snap.PendingSteps++
		case StepCommitted:
			snap.CommittedSteps++
		case StepCompensated:
			snap.CompensatedSteps++
		case StepFailed:
			snap.FailedSteps++
		case StepSkipped:
			snap.SkippedSteps++
		}
	}

	return snap
}

// RegisterQueryHandler registers a Temporal Workflow Query Handler that returns
// the Saga's live Snapshot so operators can inspect compensation progress from
// the Temporal Web UI or CLI.
func (s *Saga) RegisterQueryHandler(ctx workflow.Context, queryType string) error {
	return workflow.SetQueryHandler(ctx, queryType, func() (Snapshot, error) {
		return s.Snapshot(), nil
	})
}
