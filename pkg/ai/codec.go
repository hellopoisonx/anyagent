package ai

import (
	"encoding/json"
	"fmt"
)

// Input is a sealed interface (Message, ToolCall, ToolResult, Reasoning);
// encoding/json cannot round-trip interface values directly, so items are
// wrapped in a kind-tagged envelope.

const (
	kindMessage    = "message"
	kindToolCall   = "tool_call"
	kindToolResult = "tool_result"
	kindReasoning  = "reasoning"
)

// InputJSON is the wire form of one Input: a kind tag plus the JSON-encoded
// concrete value.
type InputJSON struct {
	Kind string          `json:"kind"`
	Data json.RawMessage `json:"data"`
}

// EncodeInputs encodes items into the tagged envelope. An unknown
// implementation of the sealed interface is a defensive error.
func EncodeInputs(items []Input) ([]InputJSON, error) {
	out := make([]InputJSON, len(items))
	for i, it := range items {
		var kind string
		var data []byte
		var err error
		switch v := it.(type) {
		case Message:
			kind = kindMessage
			data, err = json.Marshal(v)
		case ToolCall:
			kind = kindToolCall
			data, err = json.Marshal(v)
		case ToolResult:
			kind = kindToolResult
			data, err = json.Marshal(v)
		case Reasoning:
			kind = kindReasoning
			data, err = json.Marshal(v)
		default:
			return nil, fmt.Errorf("ai: unknown Input implementation %T at index %d", it, i)
		}
		if err != nil {
			return nil, fmt.Errorf("ai: encode input[%d]: %w", i, err)
		}
		out[i] = InputJSON{Kind: kind, Data: data}
	}
	return out, nil
}

// DecodeInputs decodes the tagged envelope back into concrete Input values;
// an unknown Kind or malformed data is an error.
func DecodeInputs(items []InputJSON) ([]Input, error) {
	out := make([]Input, len(items))
	for i, it := range items {
		fail := func(err error) ([]Input, error) {
			return nil, fmt.Errorf("ai: decode input[%d] kind %q: %w", i, it.Kind, err)
		}
		switch it.Kind {
		case kindMessage:
			var v Message
			if err := json.Unmarshal(it.Data, &v); err != nil {
				return fail(err)
			}
			out[i] = v
		case kindToolCall:
			var v ToolCall
			if err := json.Unmarshal(it.Data, &v); err != nil {
				return fail(err)
			}
			out[i] = v
		case kindToolResult:
			var v ToolResult
			if err := json.Unmarshal(it.Data, &v); err != nil {
				return fail(err)
			}
			out[i] = v
		case kindReasoning:
			var v Reasoning
			if err := json.Unmarshal(it.Data, &v); err != nil {
				return fail(err)
			}
			out[i] = v
		default:
			return nil, fmt.Errorf("ai: unknown input kind %q at index %d", it.Kind, i)
		}
	}
	return out, nil
}
