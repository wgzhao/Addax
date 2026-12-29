package streamreader

import (
	"encoding/json"
	"testing"
)

func TestPlanSplitCountSemantics(t *testing.T) {
	tests := []struct {
		name        string
		param       string
		concurrency int
		wantSplits  int
		wantRows    int64
	}{
		{
			name:        "default small sliceRecordCount matches concurrency",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":100}`,
			concurrency: 5,
			wantSplits:  5,
			wantRows:    500,
		},
		{
			name:        "default large sliceRecordCount still matches concurrency",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":10000}`,
			concurrency: 5,
			wantSplits:  5,
			wantRows:    50000,
		},
		{
			name:        "explicit splitCount overrides concurrency without changing total rows",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":1000,"splitCount":2}`,
			concurrency: 5,
			wantSplits:  2,
			wantRows:    5000,
		},
		{
			name:        "explicit splitCount=1 produces single split",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":1000,"splitCount":1}`,
			concurrency: 5,
			wantSplits:  1,
			wantRows:    5000,
		},
		{
			name:        "splitCount takes precedence over splitsPerChannel",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":1000,"splitCount":3,"splitsPerChannel":4}`,
			concurrency: 5,
			wantSplits:  3,
			wantRows:    5000,
		},
		{
			name:        "explicit splitsPerChannel remains supported",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":100,"splitsPerChannel":3}`,
			concurrency: 5,
			wantSplits:  15,
			wantRows:    500,
		},
		{
			name:        "splitCount capped at totalRows to avoid empty splits",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":1,"splitCount":10}`,
			concurrency: 3,
			wantSplits:  3,
			wantRows:    3,
		},
		{
			name:        "concurrency less than 1 clamped to 1",
			param:       `{"column":[{"type":"long","value":"1"}],"sliceRecordCount":50}`,
			concurrency: 0,
			wantSplits:  1,
			wantRows:    50,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reader{}
			if err := r.Init(json.RawMessage(tc.param)); err != nil {
				t.Fatalf("Init() failed: %v", err)
			}
			splits, err := r.Plan(tc.concurrency)
			if err != nil {
				t.Fatalf("Plan() failed: %v", err)
			}
			if len(splits) != tc.wantSplits {
				t.Fatalf("got %d splits, want %d", len(splits), tc.wantSplits)
			}

			var totalRows int64
			var expectedOffset int64
			for i, sp := range splits {
				var pl splitPayload
				if err := json.Unmarshal(sp.Payload, &pl); err != nil {
					t.Fatalf("split[%d] invalid payload: %v", i, err)
				}
				if pl.StartOrdinal != expectedOffset {
					t.Fatalf("split[%d] startOrdinal = %d, want %d", i, pl.StartOrdinal, expectedOffset)
				}
				if pl.Count <= 0 {
					t.Fatalf("split[%d] count = %d, want > 0", i, pl.Count)
				}
				expectedOffset += pl.Count
				totalRows += pl.Count
			}
			if totalRows != tc.wantRows {
				t.Fatalf("total rows = %d, want %d", totalRows, tc.wantRows)
			}
		})
	}
}
