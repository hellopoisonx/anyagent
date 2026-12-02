package webproto

import (
	"encoding/json"
	"testing"
)

func TestRunFrameTypedEventRoundTrip(t *testing.T) {
	approved := true
	frame := RunFrame{
		Event: &RunEvent{
			Type:       KindError,
			CallID:     "c1",
			Permission: PermExec,
			Approved:   &approved,
			Output:     "boom",
		},
	}
	raw, err := json.Marshal(frame)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded RunFrame
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded.Event == nil || decoded.Event.Type != KindError || decoded.Event.Output != "boom" ||
		decoded.Event.Permission != PermExec || decoded.Event.Approved == nil || !*decoded.Event.Approved {
		t.Fatalf("decoded = %+v (event=%+v)", decoded, decoded.Event)
	}
}
