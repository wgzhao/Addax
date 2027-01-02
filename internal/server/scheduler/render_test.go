package scheduler

import (
	"encoding/json"
	"testing"
	"time"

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

func TestRenderCollectionJobAppliesRdbmsWriterTemplatePreSql(t *testing.T) {
	wR := `{
  "name": "${name}",
  "parameter": {
    "username": "${username}",
    "password": "${password}",
    "writeMode": "insert",
    "column": [
      ${column}
    ],
    "preSql": [
      "truncate table @table"
    ],
    "connection": {
      "jdbcUrl": "${jdbcUrl}",
      "table": [
        "${table}"
      ]
    }
  }
}`
	src := &store.DataSource{
		ID:     "src-1",
		Plugin: "mysqlreader",
		Kind:   "reader",
		Config: json.RawMessage(`{"username":"ro","password":"pw","connection":[{"jdbcUrl":["jdbc:mysql://src/db"]}]}`),
	}
	dst := &store.DataSource{
		ID:           "dst-1",
		Plugin:       "postgresqlwriter",
		Kind:         "writer",
		TargetFamily: store.TargetFamilyRDBMS,
		Config:       json.RawMessage(`{"username":"rw","password":"pw","connection":[{"jdbcUrl":"jdbc:postgresql://dst/db"}]}`),
	}
	col := &store.Collection{
		ID:           "col-1",
		Name:         "demo.orders",
		SourceID:     src.ID,
		SourceSchema: "demo",
		SourceTable:  "orders",
		TargetID:     dst.ID,
		TargetSchema: "public",
		TargetTable:  "orders",
		WriteMode:    "overwrite",
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}
	opts := RenderOptions{
		Templates: &JobTemplates{
			R2RJob:      store.DefaultRdbms2RdbmsJobTemplate,
			RdbmsReader: store.DefaultRdbmsReaderTemplate,
			RdbmsWriter: wR,
		},
	}

	jobRaw, _, err := RenderCollectionJobWithOptions(col, src, dst, nil, nil, store.TriggerManual, rdc, time.Unix(0, 0).UTC(), nil, opts)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithOptions: %v", err)
	}
	wp := parseWriterParam(t, jobRaw)
	preSQL, ok := wp["preSql"].([]any)
	if !ok || len(preSQL) != 1 || preSQL[0] != "truncate table @table" {
		t.Fatalf("expected writer preSql=[truncate table @table], got %#v", wp["preSql"])
	}
	if wp["writeMode"] != "insert" {
		t.Fatalf("expected writeMode=insert, got %#v", wp["writeMode"])
	}
	if wp["username"] != "rw" {
		t.Fatalf("expected datasource username=rw preserved, got %#v", wp["username"])
	}

	// Verify untouched R2R seed does not inject speed.byte=-1.
	var doc struct {
		Job struct {
			Setting map[string]any `json:"setting"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobRaw, &doc); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if _, hasSpeed := doc.Job.Setting["speed"]; hasSpeed {
		t.Fatalf("unexpected speed injected from untouched R2R template: %#v", doc.Job.Setting)
	}

	// Verify per-table WriterOverrides can explicitly clear preSql to [].
	col.WriterOverrides = json.RawMessage(`{"preSql":[]}`)
	jobRaw, _, err = RenderCollectionJobWithOptions(col, src, dst, nil, nil, store.TriggerManual, rdc, time.Unix(0, 0).UTC(), nil, opts)
	if err != nil {
		t.Fatalf("RenderCollectionJobWithOptions with override: %v", err)
	}
	wp = parseWriterParam(t, jobRaw)
	preSQL, ok = wp["preSql"].([]any)
	if !ok || len(preSQL) != 0 {
		t.Fatalf("expected writer override preSql=[], got %#v", wp["preSql"])
	}

	// Verify wR is not applied to non-RDBMS writers (e.g. streamwriter / mongodbwriter).
	col.WriterOverrides = nil
	mongoDst := &store.DataSource{ID: "dst-m", Plugin: "mongodbwriter", Kind: "writer", Config: json.RawMessage(`{"address":["127.0.0.1:27017"]}`)}
	jobRaw, _, err = RenderCollectionJobWithOptions(col, src, mongoDst, nil, nil, store.TriggerManual, rdc, time.Unix(0, 0).UTC(), nil, RenderOptions{Templates: &JobTemplates{RdbmsWriter: wR}})
	if err != nil {
		t.Fatalf("RenderCollectionJobWithOptions mongo: %v", err)
	}
	wp = parseWriterParam(t, jobRaw)
	if _, exists := wp["preSql"]; exists {
		t.Fatalf("wR preSql must not be applied to mongodbwriter, got %#v", wp["preSql"])
	}
}

func TestRenderCollectionJobSkipsUntouchedHdfsTemplateAndFailsOnBadJSON(t *testing.T) {
	src := &store.DataSource{ID: "src-1", Plugin: "mysqlreader", Kind: "reader", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://src/db"]}]}`)}
	hdfsDst := &store.DataSource{
		ID:           "dst-h",
		Plugin:       "hdfswriter",
		Kind:         "writer",
		TargetFamily: store.TargetFamilyHDFS,
		Config:       json.RawMessage(`{"defaultFS":"hdfs://mycluster","storageFormat":"orc","compressFormat":"snappy"}`),
	}
	col := &store.Collection{
		ID:           "col-h",
		Name:         "ods.orders",
		SourceID:     src.ID,
		SourceTable:  "orders",
		TargetID:     hdfsDst.ID,
		TargetSchema: "ods",
		TargetTable:  "orders",
	}
	rdc := RunDateContext{Effective: "2026-12-30", Natural: "2026-12-30", Work: "2026-12-30", Trade: "2026-12-30"}

	jobRaw, _, err := RenderCollectionJobWithOptions(col, src, hdfsDst, nil, nil, store.TriggerManual, rdc, time.Unix(0, 0).UTC(), nil, RenderOptions{
		Templates: &JobTemplates{HdfsWriter: store.DefaultHdfsWriterTemplate},
	})
	if err != nil {
		t.Fatalf("RenderCollectionJobWithOptions hdfs: %v", err)
	}
	wp := parseWriterParam(t, jobRaw)
	if wp["fileName"] != "orders" {
		t.Fatalf("untouched wH should keep fileName=orders, got %#v", wp["fileName"])
	}
	if _, hasSite := wp["hdfsSitePath"]; hasSite {
		t.Fatalf("untouched wH should not inject hdfsSitePath, got %#v", wp["hdfsSitePath"])
	}

	rdbmsDst := &store.DataSource{ID: "dst-r", Plugin: "mysqlwriter", Kind: "writer", Config: json.RawMessage(`{"connection":[{"jdbcUrl":["jdbc:mysql://dst/db"]}]}`)}
	if _, _, err := RenderCollectionJobWithOptions(col, src, rdbmsDst, nil, nil, store.TriggerManual, rdc, time.Unix(0, 0).UTC(), nil, RenderOptions{
		Templates: &JobTemplates{RdbmsWriter: `{invalid json`},
	}); err == nil {
		t.Fatalf("expected error for malformed wR template JSON")
	}
}
