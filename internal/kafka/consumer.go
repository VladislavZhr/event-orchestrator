// internal/kafka/consumer.go
package kafka

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// ProcessorFunc обробляє одне Kafka повідомлення.
// nil => успіх (можна Ack)
// error => провал (НЕ Ack => redelivery)
type ProcessorFunc func(ctx context.Context, msg kafka.Message) error

type ConsumerConfig struct {
	Workers      int           // worker goroutines
	QueueSize    int           // bounded queue size
	FetchTimeout time.Duration // bounded fetch timeout, щоб реагувати на ctx cancel
}

// Consumer: fetch loop -> bounded queue -> workers -> ack into commit manager.
type Consumer struct {
	r   *kafka.Reader
	cm  *CommitManager
	fn  ProcessorFunc
	cfg ConsumerConfig

	wg sync.WaitGroup
}

func NewConsumer(r *kafka.Reader, cm *CommitManager, fn ProcessorFunc, cfg ConsumerConfig) (*Consumer, error) {
	if r == nil {
		return nil, fmt.Errorf("consumer: reader is nil")
	}
	if cm == nil {
		return nil, fmt.Errorf("consumer: commit manager is nil")
	}
	if fn == nil {
		return nil, fmt.Errorf("consumer: processor func is nil")
	}

	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = cfg.Workers * 4
	}
	if cfg.FetchTimeout <= 0 {
		cfg.FetchTimeout = 5 * time.Second
	}

	return &Consumer{
		r:   r,
		cm:  cm,
		fn:  fn,
		cfg: cfg,
	}, nil
}

// Run запускає commit manager + workers + fetch loop.
// Правила завершення:
// - по ctx.Done() зупиняємо fetch loop
// - закриваємо jobs
// - чекаємо воркерів
// - commit manager зробить фінальний commit у своєму Run
func (c *Consumer) Run(ctx context.Context) error {
	jobs := make(chan kafka.Message, c.cfg.QueueSize)

	// 1) Commit manager loop
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		_ = c.cm.Run(ctx) // commit loop errors не валять consumer; retry на наступних циклах
	}()

	// 2) Workers
	for i := 0; i < c.cfg.Workers; i++ {
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.worker(ctx, jobs)
		}()
	}

	// 3) Fetch loop
	err := c.fetchLoop(ctx, jobs)

	// 4) Stop workers
	close(jobs)
	c.wg.Wait()

	return err
}

func (c *Consumer) worker(ctx context.Context, jobs <-chan kafka.Message) {
	for msg := range jobs {
		if err := c.fn(ctx, msg); err != nil {
			// error => no Ack => offset не комітимо => Kafka redelivery
			continue
		}
		// Успіх => Ack (commit manager сам вирішить, чи можна комітити contiguous)
		c.cm.Ack(msg.Topic, msg.Partition, msg.Offset)
	}
}

func (c *Consumer) fetchLoop(ctx context.Context, jobs chan<- kafka.Message) error {
	for {
		fctx, cancel := context.WithTimeout(ctx, c.cfg.FetchTimeout)
		msg, err := c.r.FetchMessage(fctx)
		cancel()

		if err != nil {
			// graceful shutdown
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				if ctx.Err() != nil {
					return nil
				}
				// DeadlineExceeded без cancel => просто не було меседжів у вікні timeout
				continue
			}
			return fmt.Errorf("consumer: fetch: %w", err)
		}

		// Track одразу після FetchMessage.
		c.cm.Track(msg)

		// Backpressure: bounded queue. Якщо заповнено — блокуємось тут.
		select {
		case jobs <- msg:
		case <-ctx.Done():
			return nil
		}
	}
}
