package ai

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// TestInputsRoundTrip: every sealed Input implementation survives an
// encode/decode cycle through the kind-tagged envelope, in order.
func TestInputsRoundTrip(t *testing.T) {
	want := []Input{
		Message{Role: RoleUser, Content: "hello"},
		ToolCall{CallID: "c1", Name: "search", Arguments: `{"q":"x"}`},
		ToolResult{CallID: "c1", Output: "found"},
		Reasoning{ID: "r1", Summary: "s", Content: "cot", EncryptedContent: "enc"},
	}
	items, err := EncodeInputs(want)
	if err != nil {
		t.Fatalf("EncodeInputs: %v", err)
	}
	// The envelope must itself be plain JSON: it is embedded in snapshot and
	// event documents.
	data, err := json.Marshal(items)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	for _, wantKey := range []string{`"role"`, `"content"`, `"call_id"`, `"arguments"`, `"output"`, `"encrypted_content"`} {
		if !strings.Contains(string(data), wantKey) {
			t.Errorf("marshaled envelope missing snake_case key %s: %s", wantKey, data)
		}
	}
	var decoded []InputJSON
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	got, err := DecodeInputs(decoded)
	if err != nil {
		t.Fatalf("DecodeInputs: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip = %#v, want %#v", got, want)
	}
}

// TestDecodeInputsUnknownKind: an envelope kind outside the sealed set is an
// error, not a silent skip.
func TestDecodeInputsUnknownKind(t *testing.T) {
	_, err := DecodeInputs([]InputJSON{{Kind: "image", Data: json.RawMessage(`{}`)}})
	if err == nil || !strings.Contains(err.Error(), `unknown input kind "image"`) {
		t.Fatalf("DecodeInputs error = %v, want unknown kind", err)
	}
}

// fakeInput satisfies the sealed interface inside this package to exercise
// the defensive branch.
type fakeInput struct{}

func (fakeInput) isItem() {}

// TestEncodeInputsUnknownImplementation: a foreign implementation of the
// sealed interface is a defensive error.
func TestEncodeInputsUnknownImplementation(t *testing.T) {
	_, err := EncodeInputs([]Input{fakeInput{}})
	if err == nil || !strings.Contains(err.Error(), "unknown Input implementation") {
		t.Fatalf("EncodeInputs error = %v, want unknown implementation", err)
	}
}
