package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type OutboxStatus string

const (
	OutboxNew    OutboxStatus = "NEW"
	OutboxSent   OutboxStatus = "SENT"
	OutboxFailed OutboxStatus = "FAILED"
)

type OutboxMessage struct {
	ID          int64
	EventID     string
	Topic       string
	Key         string
	Headers     map[string]string
	Payload     []byte
	Status      OutboxStatus
	Attempts    int32
	NextRetryAt *time.Time
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

type OutboxRepo struct{}

func NewOutboxRepo() *OutboxRepo { return &OutboxRepo{} }

var (
	ErrOutboxDuplicate = errors.New("outbox event already exists")
)

func (r *OutboxRepo) InsertNew(
	ctx context.Context,
	tx pgx.Tx,
	eventID string,
	topic string,
	key string,
	headers map[string]string,
	payload []byte,
	now time.Time,
) error {

	if eventID == "" || topic == "" || key == "" {
		return fmt.Errorf("outbox: eventID/topic/key must be non-empty")
	}
	if len(payload) == 0 {
		return fmt.Errorf("outbox: payload is empty")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	hb, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: marshal headers: %w", err)
	}

	const q = `
INSERT INTO zic_outbox (
  event_id, topic, key, headers, payload, status, attempts, next_retry_at, created_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, 0, NULL, $7, $7)
ON CONFLICT (event_id) DO NOTHING
`

	ct, err := tx.Exec(ctx, q, eventID, topic, key, hb, payload, string(OutboxNew), now)
	if err != nil {
		return fmt.Errorf("outbox: insert: %w", err)
	}
	if ct.RowsAffected() == 0 {
		return ErrOutboxDuplicate
	}
	return nil
}

func (r *OutboxRepo) LockBatchForPublish(
	ctx context.Context,
	tx pgx.Tx,
	limit int,
	now time.Time,
) ([]OutboxMessage, error) {

	if limit <= 0 {
		limit = 100
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	const q = `
SELECT
  id, event_id, topic, key, headers, payload, status, attempts, next_retry_at, created_at, updated_at
FROM zic_outbox
WHERE
  (
    status = 'NEW'
    OR (status = 'FAILED' AND (next_retry_at IS NULL OR next_retry_at <= $1))
  )
ORDER BY id
LIMIT $2
FOR UPDATE SKIP LOCKED
`
	rows, err := tx.Query(ctx, q, now, limit)

	if err != nil {
		return nil, fmt.Errorf("outbox: query: %w", err)
	}
	defer rows.Close()

	var res []OutboxMessage
	for rows.Next() {
		var m OutboxMessage
		var headersJSON []byte

		if err := rows.Scan(
			&m.ID,
			&m.EventID,
			&m.Topic,
			&m.Key,
			&headersJSON,
			&m.Payload,
			&m.Status,
			&m.Attempts,
			&m.NextRetryAt,
			&m.CreatedAt,
			&m.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}

		if len(headersJSON) > 0 {
			if err := json.Unmarshal(headersJSON, &m.Headers); err != nil {
				return nil, fmt.Errorf("outbox: unmarshal headers: %w", err)
			}
		} else {
			m.Headers = map[string]string{}
		}

		res = append(res, m)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: rows: %w", err)
	}

	return res, nil
}

func (r *OutboxRepo) MarkSent(ctx context.Context, tx pgx.Tx, id int64, now time.Time) error {
	if id <= 0 {
		return fmt.Errorf("outbox: invalid id")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	const q = `
UPDATE zic_outbox
SET status = 'SENT', updated_at = $2
WHERE id = $1
`
	_, err := tx.Exec(ctx, q, id, now)
	if err != nil {
		return fmt.Errorf("outbox: mark sent: %w", err)
	}
	return nil
}

// MarkFailed ставить FAILED з backoff.
func (r *OutboxRepo) MarkFailed(ctx context.Context, tx pgx.Tx, id int64, nextRetryAt time.Time, now time.Time) error {
	if id <= 0 {
		return fmt.Errorf("outbox: invalid id")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if nextRetryAt.IsZero() {
		// допускаємо immediate retry як дефолт
		nextRetryAt = now
	}

	const q = `
UPDATE zic_outbox
SET
  status = 'FAILED',
  attempts = attempts + 1,
  next_retry_at = $2,
  updated_at = $3
WHERE id = $1
`
	_, err := tx.Exec(ctx, q, id, nextRetryAt, now)
	if err != nil {
		return fmt.Errorf("outbox: mark failed: %w", err)
	}
	return nil
}
