// cmd/orchestrator/main.go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/VladislavZhr/event-orchestrator/internal/db"
	"github.com/VladislavZhr/event-orchestrator/internal/db/repo"
	appkafka "github.com/VladislavZhr/event-orchestrator/internal/kafka"
	"github.com/VladislavZhr/event-orchestrator/internal/orchestrator"
	"github.com/VladislavZhr/event-orchestrator/internal/outbox"
	"github.com/segmentio/kafka-go"
	"golang.org/x/sync/errgroup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// ====== ENV ======
	dbDSN := mustEnv("DB_DSN")

	brokers := splitCSV(mustEnv("KAFKA_BROKERS")) // "kafka1:29092,kafka2:29092,kafka3:29092"
	ingressTopic := mustEnv("KAFKA_INGRESS_TOPIC")
	groupID := mustEnv("KAFKA_GROUP_ID")
	instanceID := strings.TrimSpace(os.Getenv("KAFKA_INSTANCE_ID")) // optional (static membership)

	// Outbox publish
	dvTopic := mustEnv("KAFKA_DV_TOPIC")

	workers := envInt("CONSUMER_WORKERS", 16)
	queueSize := envInt("CONSUMER_QUEUE_SIZE", workers*4)
	fetchTimeout := envDur("CONSUMER_FETCH_TIMEOUT", 5*time.Second)

	dbMaxConns := int32(envInt("DB_MAX_CONNS", 20))

	// Kafka tuning
	maxBytes := envInt("KAFKA_MAX_BYTES", 10e6) // 10MB

	// Producer tuning
	producerDialTimeout := envDur("KAFKA_PRODUCER_DIAL_TIMEOUT", 5*time.Second)
	producerWriteTimeout := envDur("KAFKA_PRODUCER_WRITE_TIMEOUT", 10*time.Second)
	producerAcks := appkafka.ParseAcks(envOr("KAFKA_REQUIRED_ACKS", "all"))
	producerBatchSize := envInt("KAFKA_PRODUCER_BATCH_SIZE", 100)
	producerBatchTimeout := envDur("KAFKA_PRODUCER_BATCH_TIMEOUT", 10*time.Millisecond)
	producerCompression := appkafka.ParseCompression(envOr("KAFKA_PRODUCER_COMPRESSION", "snappy"))

	// Commit manager
	commitInterval := envDur("KAFKA_COMMIT_INTERVAL", 250*time.Millisecond)

	// ====== DB ======
	pool, err := db.NewPool(ctx, db.PoolConfig{
		DSN:              dbDSN,
		MaxConns:         dbMaxConns,
		MinConns:         2,
		ConnectTimeout:   5 * time.Second,
		StatementTimeout: 5 * time.Second,
	})
	if err != nil {
		fatal(err)
	}
	defer pool.Close()

	txr := db.NewTxRunner(pool)

	// repos
	wfRepo := repo.NewWorkflowRepo()
	cbRepo := repo.NewCaseBlockRepo()
	obRepo := repo.NewOutboxRepo()

	// ====== Processor (Ingress INIT) ======
	proc := orchestrator.NewProcessor(
		txr,
		wfRepo,
		cbRepo,
		obRepo,
		orchestrator.ProcessorConfig{
			IngressBlockType: "FD_INGRESS",
			NextStage:        "DV_REQUEST",
			NextEventType:    "DV_FETCH",
			NextTopic:        dvTopic,
		},
	)

	// ====== Kafka Reader (Ingress) ======
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		GroupID:  groupID,
		Topic:    ingressTopic,
		MinBytes: 1e3, // 1KB
		MaxBytes: maxBytes,

		// CommitInterval залишаємо 0, бо комітимо вручну через CommitManager.
		CommitInterval: 0,

		// Static membership (avoid useless full rebalances on restart)
		GroupInstanceID: instanceID, // "" => disabled

		// Cooperative / incremental rebalance
		GroupBalancers: []kafka.GroupBalancer{
			kafka.CooperativeStickyBalancer(),
		},

		// Timeouts (sane defaults for lab)
		HeartbeatInterval: 3 * time.Second,
		SessionTimeout:    30 * time.Second,
		RebalanceTimeout:  60 * time.Second,
	})
	defer reader.Close()

	// ====== Commit Manager ======
	commitManager := appkafka.NewCommitManager(reader, commitInterval)

	// ====== Kafka Producer (для outbox dispatcher) ======
	producer, err := appkafka.NewProducer(appkafka.ProducerConfig{
		Brokers:      brokers,
		DialTimeout:  producerDialTimeout,
		WriteTimeout: producerWriteTimeout,
		RequiredAcks: producerAcks,
		BatchSize:    producerBatchSize,
		BatchTimeout: producerBatchTimeout,
		Compression:  producerCompression,
	})
	if err != nil {
		fatal(err)
	}
	defer producer.Close()

	// ====== Outbox Dispatcher ======
	dispatcher := outbox.NewDispatcher(
		txr,
		obRepo,
		producer, // implements outbox.Publisher
		outbox.DispatcherConfig{
			PollInterval: 250 * time.Millisecond,
			BatchSize:    200,
		},
	)

	// ====== Consumer ======
	consumer, err := appkafka.NewConsumer(
		reader,
		commitManager,
		func(ctx context.Context, msg kafka.Message) error {
			res, err := proc.ProcessIngressINIT(ctx, msg.Value)
			if err != nil {
				// error => no Ack => redelivery
				log.Printf("process failed topic=%s partition=%d offset=%d err=%v",
					msg.Topic, msg.Partition, msg.Offset, err)
				return err
			}

			if res.WasDuplicate {
				log.Printf("duplicate ignored applicationId=%s topic=%s partition=%d offset=%d",
					res.ApplicationID, msg.Topic, msg.Partition, msg.Offset)
			} else {
				log.Printf("processed applicationId=%s correlationId=%s eventId=%s topic=%s partition=%d offset=%d",
					res.ApplicationID, res.CorrelationID, res.EventID, msg.Topic, msg.Partition, msg.Offset)
			}
			return nil
		},
		appkafka.ConsumerConfig{
			Workers:      workers,
			QueueSize:    queueSize,
			FetchTimeout: fetchTimeout,
		},
	)
	if err != nil {
		fatal(err)
	}

	// ====== Run loops under one ctx ======
	eg, egctx := errgroup.WithContext(ctx)

	eg.Go(func() error { return consumer.Run(egctx) })
	eg.Go(func() error { return dispatcher.Run(egctx) })

	// Якщо хтось падає з error (не через ctx cancel) — валимо процес.
	if err := eg.Wait(); err != nil && ctx.Err() == nil {
		fatal(err)
	}

	log.Println("shutdown complete")
}

// ====== helpers ======

func mustEnv(k string) string {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		fatal(fmt.Errorf("missing env: %s", k))
	}
	return v
}

func envOr(k, def string) string {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	return v
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func envInt(k string, def int) int {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		fatal(fmt.Errorf("invalid int env %s=%q: %w", k, v, err))
	}
	return n
}

func envDur(k string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(k))
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		fatal(fmt.Errorf("invalid duration env %s=%q: %w", k, v, err))
	}
	return d
}

func fatal(err error) {
	log.Fatal(err)
}
