package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type Body struct {
	PayloadFormat PayloadFormat `json:"payloadFormat"`
	Raw           string        `json:"raw"`
}

type Header struct {
	Stage         string          `json:"stage"`
	ApplicationID string          `json:"applicationId"`
	CorrelationID string          `json:"correlationId,omitempty"`
	EventType     string          `json:"eventType,omitempty"`
	EventID       string          `json:"eventId,omitempty"`
	StageVersion  int64           `json:"stageVersion,omitempty"`
	CreatedAt     time.Time       `json:"createdAt"`
	ServiceData   json.RawMessage `json:"serviceData,omitempty"`
}

type Message struct {
	Header Header `json:"header"`
	Body   Body   `json:"body"`
}

type TransportMessage struct {
	Message Message `json:"message"`
}

func (t TransportMessage) ValidateIngressINIT() error {
	if t.Message.Header.ApplicationID == "" {
		return errors.New("missing header.applicationId")
	}
	if t.Message.Header.Stage == "" {
		return errors.New("missing header.stage")
	}
	if t.Message.Header.CreatedAt.IsZero() {
		return errors.New("missing/invalid header.createdAt")
	}
	if t.Message.Body.PayloadFormat == "" {
		return errors.New("missing body.payloadFormat")
	}
	if t.Message.Body.Raw == "" {
		return errors.New("missing body.raw")
	}
	return nil
}

func (pf *PayloadFormat) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("payloadFormat must be string: %w", err)
	}
	*pf = PayloadFormat(s)
	return nil
}

func (t TransportMessage) NormalizeBytes() ([]byte, error) {
	return NormalizePayload(t.Message.Body.PayloadFormat, t.Message.Body.Raw)
}
