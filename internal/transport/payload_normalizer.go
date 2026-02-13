package transport

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

type PayloadFormat string

const (
	PayloadJSONUTF8      PayloadFormat = "JSON_UTF8"
	PayloadXMLUTF8       PayloadFormat = "XML_UTF8"
	PayloadXMLWin1251Hex PayloadFormat = "XML_WIN1251_HEX"
	PayloadXMLWin1251B64 PayloadFormat = "XML_WIN1251_BASE64"
	PayloadBinaryBase64  PayloadFormat = "BINARY_BASE64"
)

var (
	ErrEmptyRaw      = errors.New("payload raw is empty")
	ErrUnknownFormat = errors.New("unknown payload format")
	ErrInvalidHex    = errors.New("invalid hex payload")
	ErrInvalidBase64 = errors.New("invalid base64 payload")
)

func NormalizePayload(format PayloadFormat, raw string) ([]byte, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, ErrEmptyRaw
	}

	switch format {
	case PayloadJSONUTF8, PayloadXMLUTF8:
		return []byte(raw), nil

	case PayloadXMLWin1251Hex:
		b, err := hex.DecodeString(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: %s", ErrInvalidHex, err)
		}
		return b, nil

	case PayloadXMLWin1251B64, PayloadBinaryBase64:
		b, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			return nil, fmt.Errorf("%w: %s", ErrInvalidBase64, err)
		}
		return b, nil

	default:
		return nil, fmt.Errorf("%w: %s", ErrUnknownFormat, format)
	}

}
