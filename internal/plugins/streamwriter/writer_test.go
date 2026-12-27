package streamwriter

import (
	"encoding/json"
	"testing"
)

func TestWriterInitPrintBoolAndString(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    bool
		wantErr bool
	}{
		{name: "default_omitted", raw: `{}`, want: true},
		{name: "null_keeps_default", raw: `{"print":null}`, want: true},
		{name: "bool_true", raw: `{"print":true}`, want: true},
		{name: "bool_false", raw: `{"print":false}`, want: false},
		{name: "string_true", raw: `{"print":"true"}`, want: true},
		{name: "string_false", raw: `{"print":"false"}`, want: false},
		{name: "string_mixed_case", raw: `{"print":" True "}`, want: true},
		{name: "string_upper_false", raw: `{"print":"FALSE"}`, want: false},
		{name: "invalid_string", raw: `{"print":"maybe"}`, wantErr: true},
		{name: "invalid_number", raw: `{"print":1}`, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var w Writer
			err := w.Init(json.RawMessage(tc.raw), "job-1")
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %s, got nil", tc.raw)
				}
				return
			}
			if err != nil {
				t.Fatalf("Init(%s) failed: %v", tc.raw, err)
			}
			if w.print != tc.want {
				t.Fatalf("Init(%s): print = %v, want %v", tc.raw, w.print, tc.want)
			}
		})
	}
}
