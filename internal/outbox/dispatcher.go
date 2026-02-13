package outbox

import (
	"context"
	"time"

	"github.com/VladislavZhr/event-orchestrator/internal/db"
	"github.com/VladislavZhr/event-orchestrator/internal/db/repo"
	"github.com/jackc/pgx/v5"
)

type Publisher interface {
	Publish(ctx context.Context, topic string, key string, headers map[string]string, value []byte) error
}

type DispatcherConfig struct {
	PollInterval time.Duration
	BatchSize    int
}

type Dispatcher struct {
	txr  *db.TxRunner
	repo *repo.OutboxRepo
	pub  Publisher
	cfg  DispatcherConfig
}

func NewDispatcher(txr *db.TxRunner, outboxRepo *repo.OutboxRepo, pub Publisher, cfg DispatcherConfig) *Dispatcher {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 250 * time.Millisecond
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	return &Dispatcher{
		txr:  txr,
		repo: outboxRepo,
		pub:  pub,
		cfg:  cfg,
	}
}

func (d *Dispatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			for {
				n, err := d.processOnce(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					time.Sleep(200 * time.Millisecond)
					break
				}
				if n == 0 {
					break
				}
			}
		}
	}
}

func (d *Dispatcher) processOnce(ctx context.Context) (int, error) {
	now := time.Now().UTC()

	var batch []repo.OutboxMessage

	if err := d.txr.WithTx(ctx, func(tx pgx.Tx) error {
		var err error
		batch, err = d.repo.LockBatchForPublish(ctx, tx, d.cfg.BatchSize, now)
		return err
	}); err != nil {
		return 0, err
	}

	if len(batch) == 0 {
		return 0, nil
	}

	for _, m := range batch {
		if err := d.pub.Publish(ctx, m.Topic, m.Key, m.Headers, m.Payload); err != nil {
			next := nextRetry(now, m.Attempts)
			_ = d.txr.WithTx(ctx, func(tx pgx.Tx) error {
				return d.repo.MarkFailed(ctx, tx, m.ID, next, time.Now().UTC())
			})
			continue
		}

		_ = d.txr.WithTx(ctx, func(tx pgx.Tx) error {
			return d.repo.MarkSent(ctx, tx, m.ID, time.Now().UTC())
		})
	}

	return len(batch), nil
}

func nextRetry(now time.Time, attempts int32) time.Time {
	// 0 -> 0.5s, 1 -> 1s, 2 -> 2s, 3 -> 4s, capped 30s
	d := 500 * time.Millisecond
	for i := int32(0); i < attempts && d < 30*time.Second; i++ {
		d *= 2
	}
	if d > 30*time.Second {
		d = 30 * time.Second
	}
	return now.Add(d)
}
