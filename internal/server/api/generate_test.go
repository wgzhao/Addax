package api

import (
	"encoding/json"
	"testing"

	"github.com/wgzhao/addax/internal/server/store"
)

func TestBuildGeneratedJobConfigMongoDBUsesCollectionKey(t *testing.T) {
	tests := []struct {
		name       string
		dsConfig   string
		schema     string
		table      string
		wantInConn bool
	}{
		{
			name:       "flat config",
			dsConfig:   `{"address":["127.0.0.1:27017"],"authDb":"admin"}`,
			schema:     "analytics",
			table:      "events",
			wantInConn: false,
		},
		{
			name:       "connection array config",
			dsConfig:   `{"connection":[{"address":["127.0.0.1:27017"],"authDb":"admin"}]}`,
			schema:     "analytics",
			table:      "sessions",
			wantInConn: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			readerDS := &store.DataSource{
				ID:     "ds-mongo-r",
				Name:   "mongo-reader",
				Plugin: "mongodbreader",
				Kind:   "reader",
				Config: json.RawMessage(tc.dsConfig),
			}
			jobRaw, err := buildGeneratedJobConfig(readerDS, nil, generateJobRequest{
				ReaderSourceID: readerDS.ID,
				Schema:         tc.schema,
				Table:          tc.table,
				Columns:        []string{"_id", "name"},
			})
			if err != nil {
				t.Fatalf("buildGeneratedJobConfig: %v", err)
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
			paramRaw := parsed.Job.Content[0].Reader.Parameter
			var paramMap map[string]any
			if err := json.Unmarshal(paramRaw, &paramMap); err != nil {
				t.Fatalf("unmarshal reader parameter: %v", err)
			}
			if _, exists := paramMap["collectionName"]; exists {
				t.Fatalf("unexpected legacy key collectionName in reader parameter: %s", string(paramRaw))
			}

			if tc.wantInConn {
				c0 := paramMap["connection"].([]any)[0].(map[string]any)
				if c0["collection"] != tc.table {
					t.Fatalf("expected connection[0].collection=%q, got %v", tc.table, c0["collection"])
				}
				if c0["database"] != tc.schema {
					t.Fatalf("expected connection[0].database=%q, got %v", tc.schema, c0["database"])
				}
			} else {
				if paramMap["collection"] != tc.table {
					t.Fatalf("expected collection=%q, got %v", tc.table, paramMap["collection"])
				}
				if paramMap["database"] != tc.schema {
					t.Fatalf("expected database=%q, got %v", tc.schema, paramMap["database"])
				}
			}
		})
	}
}
