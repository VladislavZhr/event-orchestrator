package transport

import (
	"encoding/json"
	"fmt"
)

// Marshal серіалізує TransportMessage у JSON bytes для Kafka value.
// Тут можна централізовано вводити політику серіалізації (наприклад, canonical JSON),
// якщо колись downstream стане вибагливим.
func Marshal(m TransportMessage) ([]byte, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("transport marshal: %w", err)
	}
	return b, nil
}
