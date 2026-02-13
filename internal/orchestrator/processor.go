package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/VladislavZhr/event-orchestrator/internal/db"
	"github.com/VladislavZhr/event-orchestrator/internal/db/repo"
	"github.com/VladislavZhr/event-orchestrator/internal/transport"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type ProcessorConfig struct {
	IngressBlockType string
	NextStage        string
	NextEventType    string
	NextTopic        string
}

type Processor struct {
	txr        *db.TxRunner
	wfRepo     *repo.WorkflowRepo
	blockRepo  *repo.CaseBlockRepo
	outboxRepo *repo.OutboxRepo
	cfg        ProcessorConfig
}

// Result повертає те, що корисно для логів/метрик/commit-layer.
type Result struct {
	ApplicationID string
	CorrelationID string
	EventID       string
	Stage         string
	StageVersion  int64
	WasDuplicate  bool // workflow already existed
}

func NewProcessor(
	txr *db.TxRunner,
	wfRepo *repo.WorkflowRepo,
	blockRepo *repo.CaseBlockRepo,
	outboxRepo *repo.OutboxRepo,
	cfg ProcessorConfig,
) *Processor {
	if cfg.IngressBlockType == "" {
		cfg.IngressBlockType = "FD_INGRESS"
	}
	if cfg.NextStage == "" {
		cfg.NextStage = string(repo.StageDVRequest)
	}
	if cfg.NextEventType == "" {
		cfg.NextEventType = "DV_FETCH"
	}
	if cfg.NextTopic == "" {
		cfg.NextTopic = "DataVault_Request_Topic"
	}

	return &Processor{
		txr:        txr,
		wfRepo:     wfRepo,
		blockRepo:  blockRepo,
		outboxRepo: outboxRepo,
		cfg:        cfg,
	}
}

func (p *Processor) ProcessIngressINIT(ctx context.Context, kafkaValue []byte) (Result, error) {
	tm, err := transport.ParseIngressINIT(kafkaValue)
	if err != nil {
		return Result{}, err
	}

	appID := tm.Message.Header.ApplicationID
	now := time.Now().UTC()

	payloadBytes, err := tm.NormalizeBytes()
	if err != nil {
		return Result{}, fmt.Errorf("NormalizeBytes: %w", err)
	}

	newCorrelationID := uuid.NewString()

	var res Result
	res.ApplicationID = appID

	err = p.txr.WithTx(ctx, func(tx pgx.Tx) error {
		wf, err := p.wfRepo.CreateIfAbsent(ctx, tx, appID, newCorrelationID)
		if err != nil {
			if errors.Is(err, repo.ErrWorkflowExists) {
				res.WasDuplicate = true
				return nil
			}
			return err
		}
		res.CorrelationID = wf.CorrelationID
		res.Stage = wf.Stage
		res.StageVersion = wf.StageVersion

		if err := p.blockRepo.UpsertCaseBlock(
			ctx,
			tx,
			appID,
			p.cfg.IngressBlockType,
			payloadBytes,
			string(tm.Message.Body.PayloadFormat),
			now,
		); err != nil {
			return err
		}

		nextStageVersion := int64(1)
		eventType := p.cfg.NextEventType
		eventID := wf.CorrelationID + ":" + fmt.Sprintf("%d", nextStageVersion) + ":" + eventType

		out := transport.TransportMessage{
			Message: transport.Message{
				Header: transport.Header{
					Stage:         p.cfg.NextStage,
					ApplicationID: appID,
					CorrelationID: wf.CorrelationID,
					EventType:     eventType,
					EventID:       eventID,
					StageVersion:  nextStageVersion,
					CreatedAt:     tm.Message.Header.CreatedAt,
					ServiceData:   tm.Message.Header.ServiceData,
				},
				Body: tm.Message.Body,
			},
		}
		outBytes, err := transport.Marshal(out)
		if err != nil {
			return fmt.Errorf("transport.Marshal: %w", err)
		}
		headers := map[string]string{
			"eventId":       eventID,
			"eventType":     eventType,
			"correlationId": wf.CorrelationID,
			"stage":         p.cfg.NextStage,
			"stageVersion":  fmt.Sprintf("%d", nextStageVersion),
		}

		if err := p.outboxRepo.InsertNew(
			ctx,
			tx,
			eventID,
			p.cfg.NextTopic,
			wf.CorrelationID, // Kafka key
			headers,
			outBytes,
			now,
		); err != nil {

			if errors.Is(err, repo.ErrOutboxDuplicate) {
				return nil
			}
			return err
		}

		res.EventID = eventID
		res.Stage = p.cfg.NextStage
		res.StageVersion = nextStageVersion

		return nil
	})
	if err != nil {
		return Result{}, err
	}
	return res, nil
}
