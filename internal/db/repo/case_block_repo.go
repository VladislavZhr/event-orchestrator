package repo

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type CaseBlockRepo struct{}

func NewCaseBlockRepo() *CaseBlockRepo { return &CaseBlockRepo{} }

func (r *CaseBlockRepo) UpsertCaseBlock(
	ctx context.Context,
	tx pgx.Tx,
	applicationID string,
	blockType string,
	payloadBytes []byte,
	payloadFormat string,
	now time.Time,
) error {

	if applicationID == "" {
		return fmt.Errorf("applicationID is required")
	}

	if blockType == "" {
		return fmt.Errorf("case_block: blockType is empty")
	}
	if len(payloadBytes) == 0 {
		return fmt.Errorf("case_block: payloadBytes is empty")
	}
	if payloadFormat == "" {
		return fmt.Errorf("case_block: payloadFormat is empty")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	const q = `INSERT INTO zic_case_block (
			  application_id,
			  block_type,
			  payload_bytes,
			  payload_format,
			  created_at,
			  updated_at
			)
			VALUES ($1, $2, $3, $4, $5, $5)
			ON CONFLICT (application_id, block_type) DO UPDATE
			SET
			  payload_bytes = EXCLUDED.payload_bytes,
			  payload_format = EXCLUDED.payload_format,
			  updated_at = EXCLUDED.updated_at`

	ct, err := tx.Exec(ctx, q, applicationID, blockType, payloadBytes, payloadFormat, now)

	if err != nil {
		return fmt.Errorf("UpsertCaseBlock: exec: %w", err)
	}

	if ct.RowsAffected() == 0 {
		return fmt.Errorf("UpsertCaseBlock: no rows affected")
	}

	return nil

}
