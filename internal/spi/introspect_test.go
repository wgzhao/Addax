package spi

import (
	"context"
	"encoding/json"
	"testing"
)

type stubIntrospector struct{}

func (stubIntrospector) TestConnection(context.Context, json.RawMessage) error { return nil }
func (stubIntrospector) ListSchemas(context.Context, json.RawMessage) ([]string, error) {
	return []string{"public"}, nil
}
func (stubIntrospector) ListTables(context.Context, json.RawMessage, string) ([]TableBrief, error) {
	return []TableBrief{{Schema: "public", Name: "users", Type: "TABLE"}}, nil
}
func (stubIntrospector) DescribeTable(context.Context, json.RawMessage, string, string) (*TableMetadata, error) {
	return &TableMetadata{Schema: "public", Name: "users"}, nil
}

func TestIntrospectorAndDescriptorRegistry(t *testing.T) {
	const name = "teststubreader"
	t.Cleanup(func() {
		regMu.Lock()
		delete(introspectors, name)
		delete(descriptors, name)
		delete(readers, name)
		regMu.Unlock()
	})

	RegisterReader(name, func() Reader { return nil })
	RegisterIntrospector(stubIntrospector{}, name)

	got, ok := GetIntrospector("TESTSTUBREADER")
	if !ok || got == nil {
		t.Fatalf("expected introspector for %s", name)
	}

	// Fallback descriptor should be synthesized when no explicit descriptor is registered.
	desc, ok := GetDescriptor(name)
	if !ok {
		t.Fatalf("expected synthesized descriptor for %s", name)
	}
	if desc.Kind != "reader" || len(desc.Capabilities) != 1 || desc.Capabilities[0] != "introspect" {
		t.Fatalf("unexpected synthesized descriptor: %+v", desc)
	}

	// Explicit descriptor should override the synthesized one.
	RegisterDescriptor(PluginDescriptor{
		Name:         name,
		Kind:         "reader",
		Family:       "rdbms",
		Capabilities: []string{"introspect", "split_pk"},
		Params: []ParamSpec{
			{Name: "username", Type: "string"},
			{Name: "password", Type: "string", Secret: true},
		},
	})

	desc, ok = GetDescriptor(name)
	if !ok {
		t.Fatalf("expected explicit descriptor for %s", name)
	}
	if desc.Family != "rdbms" || len(desc.Params) != 2 || !desc.Params[1].Secret {
		t.Fatalf("unexpected explicit descriptor: %+v", desc)
	}

	// Mutating returned slice must not corrupt registry state.
	desc.Params[0].Name = "mutated"
	again, _ := GetDescriptor(name)
	if again.Params[0].Name != "username" {
		t.Fatalf("registry descriptor was mutated: %+v", again.Params[0])
	}
}
