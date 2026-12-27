package config

import (
	"encoding/json"
	"testing"
)

func TestFlexBoolUnmarshal(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    bool
		wantErr bool
	}{
		{name: "bool_true", raw: `true`, want: true},
		{name: "bool_false", raw: `false`, want: false},
		{name: "string_true", raw: `"true"`, want: true},
		{name: "string_false", raw: `"false"`, want: false},
		{name: "string_upper_true", raw: `" TRUE "`, want: true},
		{name: "string_mixed_false", raw: `"False"`, want: false},
		{name: "string_empty", raw: `""`, want: false},
		{name: "null", raw: `null`, want: false},
		{name: "invalid_string", raw: `"yes"`, wantErr: true},
		{name: "invalid_number", raw: `1`, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b FlexBool
			err := json.Unmarshal([]byte(tc.raw), &b)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %s, got nil", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("Unmarshal(%s) failed: %v", tc.raw, err)
			}
			if b.Bool() != tc.want {
				t.Fatalf("Unmarshal(%s) = %v, want %v", tc.raw, b.Bool(), tc.want)
			}
		})
	}
}

func TestFlexBoolPointerDefault(t *testing.T) {
	type sample struct {
		Flag *FlexBool `json:"flag"`
	}
	var s sample
	if err := json.Unmarshal([]byte(`{}`), &s); err != nil {
		t.Fatal(err)
	}
	if !s.Flag.BoolOr(true) || s.Flag.BoolPtr() != nil {
		t.Fatalf("omitted pointer should be nil and fall back to default")
	}
	if err := json.Unmarshal([]byte(`{"flag":"false"}`), &s); err != nil {
		t.Fatal(err)
	}
	if s.Flag.BoolOr(true) {
		t.Fatalf("expected false for string \"false\"")
	}
	if ptr := s.Flag.BoolPtr(); ptr == nil || *ptr != false {
		t.Fatalf("expected BoolPtr() = &false, got %v", ptr)
	}
}
