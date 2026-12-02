package tools

import (
	"context"
	"testing"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

func TestRegisterNilPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Register(nil) did not panic")
		}
	}()
	Register(nil)
}

func TestRegisterNilParametersInjectsDefaultObjectSchema(t *testing.T) {
	def := Definition{
		Tool: ai.Tool{
			Name:        "nil_params_tool",
			Description: "tool with nil parameters",
			Parameters:  nil,
		},
		Visibility: VisibilityPreinstalled,
		Enabled:    true,
	}
	Register(stubTool{def: def, out: "ok-nil-params"})

	gotDef, ok := DefinitionForTenant("", "nil_params_tool")
	if !ok {
		t.Fatal("DefinitionForTenant(\"\", nil_params_tool) = false, want true")
	}
	if gotDef.Parameters["type"] != "object" {
		t.Errorf("schema type = %v, want object", gotDef.Parameters["type"])
	}
	props, _ := gotDef.Parameters["properties"].(map[string]any)
	if _, hasAsync := props[AsyncParam]; !hasAsync {
		t.Errorf("injected schema missing %q property: %#v", AsyncParam, gotDef.Parameters)
	}

	b := bus.New()
	defer b.Close()
	ex := NewExecutor(b, "", "ag-nil-params")
	res := ex.Run(context.Background(), ai.ToolCall{
		CallID:    "c_nil",
		Name:      "nil_params_tool",
		Arguments: `{"async": false}`,
	})
	if res.Result.Output != "ok-nil-params" {
		t.Errorf("Run output = %q, want ok-nil-params", res.Result.Output)
	}
}

func TestRegisterReservedAsyncParamPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Register with reserved async param did not panic")
		}
	}()
	def := stubDef("reserved_async_tool")
	def.Parameters = map[string]any{
		"type": "object",
		"properties": map[string]any{
			AsyncParam: map[string]any{"type": "boolean"},
		},
	}
	Register(stubTool{def: def})
}
