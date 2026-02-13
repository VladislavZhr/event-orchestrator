// internal/kafka/producer.go
package kafka

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

type ProducerConfig struct {
	Brokers []string

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	RequiredAcks kafka.RequiredAcks

	BatchSize    int
	BatchTimeout time.Duration

	Compression kafka.Compression
}

type Producer struct {
	w *kafka.Writer
}

func NewProducer(cfg ProducerConfig) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka producer: brokers is empty")
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	// Important: RequiredAcks is int, value 0 can mean RequireNone.
	// Don't treat 0 as "unset". If caller wants default, set it explicitly.
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.BatchTimeout <= 0 {
		cfg.BatchTimeout = 10 * time.Millisecond
	}

	transport := &kafka.Transport{
		DialTimeout: cfg.DialTimeout,
		IdleTimeout: 30 * time.Second,
		MetadataTTL: 60 * time.Second,
	}

	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Transport:    transport,
		RequiredAcks: cfg.RequiredAcks,
		BatchSize:    cfg.BatchSize,
		BatchTimeout: cfg.BatchTimeout,
		WriteTimeout: cfg.WriteTimeout,
		Compression:  cfg.Compression,
	}

	return &Producer{w: w}, nil
}

func (p *Producer) Close() error {
	if p == nil || p.w == nil {
		return nil
	}
	return p.w.Close()
}

func (p *Producer) Publish(ctx context.Context, topic string, key string, headers map[string]string, value []byte) error {
	if p == nil || p.w == nil {
		return fmt.Errorf("kafka producer: nil writer")
	}
	if topic == "" {
		return fmt.Errorf("kafka producer: topic is empty")
	}
	if key == "" {
		return fmt.Errorf("kafka producer: key is empty")
	}
	if len(value) == 0 {
		return fmt.Errorf("kafka producer: value is empty")
	}

	hs := make([]kafka.Header, 0, len(headers))
	for k, v := range headers {
		hs = append(hs, kafka.Header{Key: k, Value: []byte(v)})
	}

	msg := kafka.Message{
		Topic:   topic,
		Key:     []byte(key),
		Value:   value,
		Headers: hs,
		Time:    time.Now().UTC(),
	}

	if err := p.w.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka producer: write: %w", err)
	}
	return nil
}

// ===== parsing helpers for env-driven config =====

// ParseAcks: "0" | "1" | "all"
func ParseAcks(s string) kafka.RequiredAcks {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "0":
		return kafka.RequireNone
	case "1", "":
		return kafka.RequireOne
	case "all", "-1":
		return kafka.RequireAll
	default:
		panic(fmt.Errorf("invalid KAFKA_REQUIRED_ACKS=%q (use 0|1|all)", s))
	}
}

// ParseCompression: none|snappy|gzip|lz4|zstd
func ParseCompression(s string) kafka.Compression {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "none":
		return 0
	case "", "snappy":
		return kafka.Snappy
	case "gzip":
		return kafka.Gzip
	case "lz4":
		return kafka.Lz4
	case "zstd":
		return kafka.Zstd
	default:
		panic(fmt.Errorf("invalid KAFKA_PRODUCER_COMPRESSION=%q (use none|snappy|gzip|lz4|zstd)", s))
	}
}
