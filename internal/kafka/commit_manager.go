// internal/kafka/commit_manager.go
package kafka

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// CommitManager керує offset commits per (topic,partition).
// Вимога для коректності при паралельній обробці:
// - fetch loop викликає Track(msg) коли повідомлення взято в роботу
// - worker викликає Ack(msg) тільки після успішного завершення (DB commit)
type CommitManager struct {
	r *kafka.Reader

	mu sync.Mutex
	// states[key] where key = topic|partition
	states map[string]*partitionState

	trackCh chan kafka.Message
	ackCh   chan kafka.Message
	wakeup  chan struct{}

	commitInterval time.Duration
}

type partitionState struct {
	// base — найменший offset, який ми очікуємо закомітити наступним (contiguous).
	base    int64
	baseSet bool

	inflight map[int64]struct{}
	acked    map[int64]struct{}
}

// commitInterval = 0 => commit тільки по wakeup (коли є прогрес).
func NewCommitManager(r *kafka.Reader, commitInterval time.Duration) *CommitManager {
	if commitInterval < 0 {
		commitInterval = 0
	}
	return &CommitManager{
		r:              r,
		states:         make(map[string]*partitionState),
		trackCh:        make(chan kafka.Message, 4096),
		ackCh:          make(chan kafka.Message, 4096),
		wakeup:         make(chan struct{}, 1),
		commitInterval: commitInterval,
	}
}

// Track: повідомлення взято в роботу.
// ВАЖЛИВО: Track/Ack не можна “дропати”. Якщо канали переповнені — йдемо синхронним шляхом.
func (m *CommitManager) Track(msg kafka.Message) {
	select {
	case m.trackCh <- msg:
		return
	default:
		m.onTrack(msg) // fallback sync path
	}
}

// Ack: повідомлення успішно оброблене (після DB commit).
func (m *CommitManager) Ack(topic string, partition int, offset int64) {
	msg := kafka.Message{Topic: topic, Partition: partition, Offset: offset}
	select {
	case m.ackCh <- msg:
		return
	default:
		m.onAck(msg) // fallback sync path
	}
}

func (m *CommitManager) Run(ctx context.Context) error {
	var ticker *time.Ticker
	var tickC <-chan time.Time
	if m.commitInterval > 0 {
		ticker = time.NewTicker(m.commitInterval)
		tickC = ticker.C
		defer ticker.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			_ = m.commitReady(ctx)
			return ctx.Err()

		case msg := <-m.trackCh:
			m.onTrack(msg)

		case msg := <-m.ackCh:
			m.onAck(msg)

		case <-m.wakeup:
			_ = m.commitReady(ctx)

		case <-tickC:
			_ = m.commitReady(ctx)
		}
	}
}

func (m *CommitManager) key(topic string, partition int) string {
	return fmt.Sprintf("%s|%d", topic, partition)
}

func (m *CommitManager) stateFor(topic string, partition int) *partitionState {
	k := m.key(topic, partition)
	st, ok := m.states[k]
	if !ok {
		st = &partitionState{
			inflight: make(map[int64]struct{}),
			acked:    make(map[int64]struct{}),
		}
		m.states[k] = st
	}
	return st
}

func (m *CommitManager) onTrack(msg kafka.Message) {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := m.stateFor(msg.Topic, msg.Partition)
	st.inflight[msg.Offset] = struct{}{}

	if !st.baseSet || msg.Offset < st.base {
		st.base = msg.Offset
		st.baseSet = true
	}
}

func (m *CommitManager) onAck(msg kafka.Message) {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := m.stateFor(msg.Topic, msg.Partition)
	st.acked[msg.Offset] = struct{}{}

	if !st.baseSet {
		st.base = msg.Offset
		st.baseSet = true
	}

	select {
	case m.wakeup <- struct{}{}:
	default:
	}
}

func (m *CommitManager) commitReady(ctx context.Context) error {
	type commitTarget struct {
		topic     string
		partition int
		offset    int64 // last contiguous processed offset
	}

	var targets []commitTarget

	m.mu.Lock()
	for k, st := range m.states {
		if !st.baseSet {
			continue
		}

		progressed := false
		var lastContiguous int64 = -1

		for {
			if _, ok := st.acked[st.base]; !ok {
				break
			}
			delete(st.acked, st.base)
			delete(st.inflight, st.base)

			lastContiguous = st.base
			st.base++
			progressed = true
		}

		if progressed && lastContiguous >= 0 {
			var topic string
			var partition int
			_, _ = fmt.Sscanf(k, "%[^|]|%d", &topic, &partition)
			targets = append(targets, commitTarget{
				topic:     topic,
				partition: partition,
				offset:    lastContiguous,
			})
		}
	}
	m.mu.Unlock()

	if len(targets) == 0 {
		return nil
	}

	for _, t := range targets {
		msg := kafka.Message{
			Topic:     t.topic,
			Partition: t.partition,
			Offset:    t.offset,
		}
		if err := m.r.CommitMessages(ctx, msg); err != nil {
			return fmt.Errorf("commit manager: commit topic=%s partition=%d offset=%d: %w",
				t.topic, t.partition, t.offset, err)
		}
	}

	return nil
}
