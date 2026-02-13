package transport

import (
	"encoding/json"
	"fmt"
)

func ParseIngressINIT(value []byte) (TransportMessage, error) {
	var tm TransportMessage
	if len(value) == 0 {
		return tm, fmt.Errorf("empty kafka message value")
	}

	if err := json.Unmarshal(value, &tm); err != nil {
		return tm, fmt.Errorf("invalid json transport message: %w", err)
	}

	if err := tm.ValidateIngressINIT(); err != nil {
		return tm, fmt.Errorf("invalid transport contract: %w", err)
	}

	return tm, nil
}
