package repo

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

type WorkflowStage string

const (
	StageINIT      WorkflowStage = "INIT"
	StageDVRequest               = "DV_REQUEST"
)

var (
	ErrWorkflowExists = errors.New("workflow already exists")
)

type WorkflowRow struct {
	ApplicationID string
	CorrelationID string
	Stage         string
	StageVersion  int64
}

type WorkflowRepo struct{}

func NewWorkflowRepo() *WorkflowRepo { return &WorkflowRepo{} }

func (r *WorkflowRepo) CreateIfAbsent(
	ctx context.Context,
	tx pgx.Tx,
	applicationID string,
	correlationID string,
) (WorkflowRow, error) {

	if applicationID == "" {
		return WorkflowRow{}, fmt.Errorf("applicationID is required")
	}

	if correlationID == "" {
		return WorkflowRow{}, fmt.Errorf("correlationID is required")
	}

	const q = `INSERT INTO zic_workflow (application_id, correlation_id, stage, stage_version)
				VALUES ($1, $2, $3, $4)
				ON CONFLICT (application_id) DO NOTHING
				RETURNING application_id, correlation_id, stage, stage_version`

	var row WorkflowRow

	err := tx.QueryRow(ctx, q, applicationID, correlationID, string(StageINIT), int64(0)).
		Scan(&row.ApplicationID, &row.CorrelationID, &row.Stage, &row.StageVersion)

	if err == nil {
		return row, nil
	}

	if errors.Is(err, pgx.ErrNoRows) {
		return WorkflowRow{}, ErrWorkflowExists
	}

	return WorkflowRow{}, fmt.Errorf("workflow: insert: %w", err)
}
