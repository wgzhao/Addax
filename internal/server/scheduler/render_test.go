package scheduler

import (
	"encoding/json"
	"testing"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestRenderCollectionJobMongoDBUsesCollectionKey(t *testing.T) {
	tests := []struct {
		name         string
		srcConfig    string
		sourceSchema string
		sourceTable  string
		wantInConn   bool
	}{
		{
			name:         "flat config",
			srcConfig:    `{"address":["127.0.0.1:27017"],"authDb":"admin"}`,
			sourceSchema: "demo",
			sourceTable:  "users",
			wantInConn:   false,
		},
		{
			name:         "connection array config",
			srcConfig:    `{"connection":[{"address":["127.0.0.1:27017"],"authDb":"admin"}]}`,
			sourceSchema: "demo",
			sourceTable:  "orders",
			wantInConn:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			col := &store.Collection{
				ID:           "col-mongo-1",
				Name:         tc.sourceSchema + "." + tc.sourceTable,
				SourceID:     "ds-mongo-1",
				SourceSchema: tc.sourceSchema,
				SourceTable:  tc.sourceTable,
				Parallelism:  1,
			}
			src := &store.DataSource{
				ID:      "ds-mongo-1",
				Name:    "mongo-src",
				Plugin:  "mongodbreader",
				Kind:    "reader",
				Enabled: true,
				Config:  json.RawMessage(tc.srcConfig),
			}

			jobRaw, _, err := RenderCollectionJob(col, src, nil, nil, nil, store.TriggerManual, "2026-12-30", nil)
			if err != nil {
				t.Fatalf("RenderCollectionJob: %v", err)
			}

			var parsed struct {
				Job struct {
					Content []struct {
						Reader struct {
							Parameter json.RawMessage `json:"parameter"`
						} `json:"reader"`
					} `json:"content"`
				} `json:"job"`
			}
			if err := json.Unmarshal(jobRaw, &parsed); err != nil {
				t.Fatalf("unmarshal job: %v", err)
			}
			if len(parsed.Job.Content) != 1 {
				t.Fatalf("expected 1 content item, got %d", len(parsed.Job.Content))
			}

			paramRaw := parsed.Job.Content[0].Reader.Parameter
			var paramMap map[string]any
			if err := json.Unmarshal(paramRaw, &paramMap); err != nil {
				t.Fatalf("unmarshal reader parameter: %v", err)
			}
			if _, exists := paramMap["collectionName"]; exists {
				t.Fatalf("unexpected legacy key collectionName in reader parameter: %s", string(paramRaw))
			}

			if tc.wantInConn {
				conns, ok := paramMap["connection"].([]any)
				if !ok || len(conns) == 0 {
					t.Fatalf("expected connection array in reader parameter: %s", string(paramRaw))
				}
				c0 := conns[0].(map[string]any)
				if c0["collection"] != tc.sourceTable {
					t.Fatalf("expected connection[0].collection=%q, got %v", tc.sourceTable, c0["collection"])
				}
				if c0["database"] != tc.sourceSchema {
					t.Fatalf("expected connection[0].database=%q, got %v", tc.sourceSchema, c0["database"])
				}
				if _, hasTable := c0["table"]; hasTable {
					t.Fatalf("unexpected table key in mongodb connection[0]: %s", string(paramRaw))
				}
			} else {
				if paramMap["collection"] != tc.sourceTable {
					t.Fatalf("expected collection=%q, got %v", tc.sourceTable, paramMap["collection"])
				}
				if paramMap["database"] != tc.sourceSchema {
					t.Fatalf("expected database=%q, got %v", tc.sourceSchema, paramMap["database"])
				}
			}
		})
	}
}
