// Package json is a thin wrapper over the standard library's encoding/json, the one JSON codec Keel uses internally
// (event payloads, task payloads, HTTP client bodies), so a value encodes the same way on every path.
//
// It behaves exactly like encoding/json; empty input is an error ("unexpected end of JSON input"), so an empty message
// body or payload never decodes into the zero value. See docs/utilities.md.
package json

import stdjson "encoding/json"

// Marshal serialises v to a JSON string, with map keys in order.
func Marshal(v any) (string, error) {
	output, err := MarshalToBytes(v)
	if err != nil {
		return "", err
	}
	return string(output), nil
}

// MarshalOrDefault is like Marshal but returns def on failure, for places like logging where the error is not worth handling.
func MarshalOrDefault(v any, def string) string {
	output, err := MarshalToBytes(v)
	if err != nil {
		return def
	}
	return string(output)
}

// MarshalToBytes is like Marshal but returns a byte slice.
func MarshalToBytes(v any) ([]byte, error) {
	return stdjson.Marshal(v)
}

// Unmarshal deserialises a JSON string into v.
func Unmarshal(data string, v any) error {
	return UnmarshalBytes([]byte(data), v)
}

// UnmarshalBytes deserialises JSON bytes into v.
func UnmarshalBytes(data []byte, v any) error {
	return stdjson.Unmarshal(data, v)
}
