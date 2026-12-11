package idempotency

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/Shrimaan15/IDEL/internal/domain"
)

type canonicalRequest struct {
	Currency string                  `json:"currency"`
	Entries  []domain.RequestPosting `json:"entries"`
}

type requestEnvelope struct {
	Method  string            `json:"method"`
	Path    string            `json:"path"`
	Headers map[string]string `json:"headers"`
	Body    json.RawMessage   `json:"body"`
}

func HashRequest(req domain.PostRequest) (string, error) {
	entries := append([]domain.RequestPosting(nil), req.Entries...)
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].AccountID != entries[j].AccountID {
			return entries[i].AccountID < entries[j].AccountID
		}
		if entries[i].Direction != entries[j].Direction {
			return entries[i].Direction < entries[j].Direction
		}
		return entries[i].Amount < entries[j].Amount
	})
	payload, err := json.Marshal(canonicalRequest{
		Currency: req.Currency,
		Entries:  entries,
	})
	if err != nil {
		return "", err
	}
	return hashBytes(payload), nil
}

func HashHTTPRequest(method, requestPath string, headers http.Header, body []byte) (string, error) {
	canonicalBody, err := CanonicalizeJSON(body)
	if err != nil {
		return "", fmt.Errorf("canonicalize JSON request body: %w", err)
	}
	envelope := requestEnvelope{
		Method:  strings.ToUpper(strings.TrimSpace(method)),
		Path:    normalizePath(requestPath),
		Headers: canonicalRelevantHeaders(headers),
		Body:    canonicalBody,
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return "", fmt.Errorf("encode canonical HTTP request: %w", err)
	}
	return hashBytes(payload), nil
}

func CanonicalizeJSON(body []byte) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err == nil {
		return nil, fmt.Errorf("request body contains multiple JSON values")
	} else if !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("invalid trailing JSON: %w", err)
	}
	canonical, err := appendCanonicalJSON(nil, value)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(canonical), nil
}

func appendCanonicalJSON(destination []byte, value any) ([]byte, error) {
	switch typed := value.(type) {
	case nil:
		return append(destination, "null"...), nil
	case bool:
		return strconv.AppendBool(destination, typed), nil
	case string:
		encoded, err := json.Marshal(typed)
		if err != nil {
			return nil, err
		}
		return append(destination, encoded...), nil
	case json.Number:
		canonical, err := canonicalNumber(typed.String())
		if err != nil {
			return nil, err
		}
		return append(destination, canonical...), nil
	case []any:
		destination = append(destination, '[')
		for index, element := range typed {
			if index > 0 {
				destination = append(destination, ',')
			}
			var err error
			destination, err = appendCanonicalJSON(destination, element)
			if err != nil {
				return nil, err
			}
		}
		return append(destination, ']'), nil
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		destination = append(destination, '{')
		for index, key := range keys {
			if index > 0 {
				destination = append(destination, ',')
			}
			encodedKey, err := json.Marshal(key)
			if err != nil {
				return nil, err
			}
			destination = append(destination, encodedKey...)
			destination = append(destination, ':')
			destination, err = appendCanonicalJSON(destination, typed[key])
			if err != nil {
				return nil, err
			}
		}
		return append(destination, '}'), nil
	default:
		return nil, fmt.Errorf("unsupported JSON value %T", value)
	}
}

func canonicalNumber(raw string) (string, error) {
	negative := strings.HasPrefix(raw, "-")
	unsigned := strings.TrimPrefix(raw, "-")
	mantissa := unsigned
	exponent := new(big.Int)
	if exponentIndex := strings.IndexAny(unsigned, "eE"); exponentIndex >= 0 {
		mantissa = unsigned[:exponentIndex]
		if _, ok := exponent.SetString(unsigned[exponentIndex+1:], 10); !ok {
			return "", fmt.Errorf("invalid JSON number %q", raw)
		}
	}

	fractionLength := 0
	if decimalIndex := strings.IndexByte(mantissa, '.'); decimalIndex >= 0 {
		fractionLength = len(mantissa) - decimalIndex - 1
		mantissa = mantissa[:decimalIndex] + mantissa[decimalIndex+1:]
	}
	digits := strings.TrimLeft(mantissa, "0")
	if digits == "" {
		return "0", nil
	}
	power := new(big.Int).Sub(exponent, big.NewInt(int64(fractionLength)))
	trimmedDigits := strings.TrimRight(digits, "0")
	trailingZeroes := len(digits) - len(trimmedDigits)
	power.Add(power, big.NewInt(int64(trailingZeroes)))
	if negative {
		trimmedDigits = "-" + trimmedDigits
	}
	return trimmedDigits + "e" + power.String(), nil
}

func normalizePath(requestPath string) string {
	if parsed, err := url.ParseRequestURI(requestPath); err == nil {
		requestPath = parsed.Path
	} else if queryIndex := strings.IndexAny(requestPath, "?#"); queryIndex >= 0 {
		requestPath = requestPath[:queryIndex]
	}
	cleaned := path.Clean("/" + strings.TrimLeft(requestPath, "/"))
	if cleaned == "." {
		return "/"
	}
	return cleaned
}

func canonicalRelevantHeaders(headers http.Header) map[string]string {
	canonical := make(map[string]string, 3)
	for _, name := range []string{"Accept", "Content-Type", "X-Client-ID"} {
		headerValues := headers.Values(name)
		if len(headerValues) == 0 {
			continue
		}
		values := append([]string(nil), headerValues...)
		for index, value := range values {
			value = strings.Join(strings.Fields(value), " ")
			switch name {
			case "Content-Type":
				if mediaType, parameters, err := mime.ParseMediaType(value); err == nil {
					for key, parameter := range parameters {
						if strings.EqualFold(key, "charset") {
							parameters[key] = strings.ToLower(parameter)
						}
					}
					value = mime.FormatMediaType(strings.ToLower(mediaType), parameters)
				} else {
					value = strings.ToLower(value)
				}
			case "Accept":
				value = strings.ToLower(value)
			}
			values[index] = value
		}
		sort.Strings(values)
		canonical[strings.ToLower(name)] = strings.Join(values, "\x00")
	}
	return canonical
}

func hashBytes(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
