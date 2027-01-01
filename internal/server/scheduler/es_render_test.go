package scheduler

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/store"
)

func renderESJob(t *testing.T, col *store.Collection, src *store.DataSource, mappings []store.ColumnMapping) (map[string]any, error) {
	t.Helper()
	rdc := RunDateContext{Effective: "2026-01-01", Natural: "2026-01-01", Work: "2026-01-01", Trade: "2026-01-01"}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	jobBytes, _, err := RenderCollectionJobWithOptions(col, src, nil, mappings, nil, "manual", rdc, now, nil, RenderOptions{})
	if err != nil {
		return nil, err
	}
	var job struct {
		Job struct {
			Content []struct {
				Reader struct {
					Name      string         `json:"name"`
					Parameter map[string]any `json:"parameter"`
				} `json:"reader"`
			} `json:"content"`
		} `json:"job"`
	}
	if err := json.Unmarshal(jobBytes, &job); err != nil {
		t.Fatalf("unmarshal job: %v", err)
	}
	if len(job.Job.Content) == 0 {
		t.Fatalf("job has no content: %s", jobBytes)
	}
	return job.Job.Content[0].Reader.Parameter, nil
}

func TestRenderESReaderParamMigratedAdminConfig(t *testing.T) {
	src := &store.DataSource{
		ID:     "src-es",
		Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{
			"endpoints": ["http://es1:9200", "http://es2:9200"],
			"options": {
				"insecureSkipVerify": "true",
				"connectTimeoutMs": "5000",
				"readTimeoutMs": "120000",
				"scroll": "3m",
				"batchSize": "2000",
				"searchType": "DFS_QUERY_THEN_FETCH",
				"multiThread": "true",
				"compression": "false",
				"discovery": "true"
			},
			"username": "elastic",
			"password": "secret",
			"url": "http://es1:9200"
		}`),
	}
	col := &store.Collection{
		ID:           "col-es",
		Name:         "link_customer",
		SourceID:     "src-es",
		SourceSchema: "indices",
		SourceTable:  "link_customer",
		Filter:       `{"term":{"status":"paid"}}`,
	}
	mappings := []store.ColumnMapping{
		{OrdinalNo: 1, SourceColumn: "cid", TargetColumn: "cid", SourceType: "bigint", TargetType: "BIGINT", SourceActive: true},
	}

	param, err := renderESJob(t, col, src, mappings)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if param["endpoint"] != "http://es1:9200,http://es2:9200" {
		t.Fatalf("endpoint = %#v", param["endpoint"])
	}
	for _, gone := range []string{"endpoints", "options", "url"} {
		if _, exists := param[gone]; exists {
			t.Fatalf("legacy key %q must be removed: %#v", gone, param)
		}
	}
	if param["index"] != "link_customer" {
		t.Fatalf("index = %#v, want bare source table", param["index"])
	}
	if param["username"] != "elastic" || param["password"] != "secret" {
		t.Fatalf("credentials lost: %#v", param)
	}
	if param["sslVerify"] != false {
		t.Fatalf("sslVerify = %#v, want false (insecureSkipVerify=true)", param["sslVerify"])
	}
	if param["connectTimeout"] != float64(5) {
		t.Fatalf("connectTimeout = %#v (%T), want 5", param["connectTimeout"], param["connectTimeout"])
	}
	if param["timeout"] != float64(120) {
		t.Fatalf("timeout = %#v (%T), want 120", param["timeout"], param["timeout"])
	}
	if param["scroll"] != "3m" || param["batchSize"] != float64(2000) {
		t.Fatalf("scroll/batchSize = %#v/%#v", param["scroll"], param["batchSize"])
	}
	if param["searchType"] != "dfs_query_then_fetch" {
		t.Fatalf("searchType = %#v", param["searchType"])
	}
	if param["multiThread"] != true || param["compression"] != false || param["discovery"] != true {
		t.Fatalf("bool options = multiThread:%#v compression:%#v discovery:%#v",
			param["multiThread"], param["compression"], param["discovery"])
	}
	searchArr, ok := param["search"].([]any)
	if !ok || len(searchArr) != 1 {
		t.Fatalf("search = %#v", param["search"])
	}
	s0, _ := searchArr[0].(map[string]any)
	query, ok := s0["query"].(map[string]any)
	if !ok {
		t.Fatalf("search[0].query must be a JSON object, got %T (%#v)", s0["query"], s0["query"])
	}
	queryBytes, _ := json.Marshal(query)
	if string(queryBytes) != `{"term":{"status":"paid"}}` {
		t.Fatalf("search[0].query = %s", queryBytes)
	}
	cols, ok := param["column"].([]any)
	if !ok || len(cols) != 1 || cols[0] != "cid" {
		t.Fatalf("column = %#v", param["column"])
	}
}

func TestRenderESReaderParamUIDefaults(t *testing.T) {
	src := &store.DataSource{
		ID:     "src-es",
		Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{
			"endpoint": "http://127.0.0.1:9200",
			"endpoints": ["http://127.0.0.1:9200"],
			"username": "elastic",
			"password": "x",
			"batchSize": "500",
			"compression": "false",
			"insecureSkipVerify": "true"
		}`),
	}
	col := &store.Collection{
		ID:           "col-es",
		Name:         "events",
		SourceID:     "src-es",
		SourceSchema: "indices",
		SourceTable:  "events",
	}
	param, err := renderESJob(t, col, src, nil)
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	if param["endpoint"] != "http://127.0.0.1:9200" {
		t.Fatalf("endpoint = %#v", param["endpoint"])
	}
	if _, exists := param["endpoints"]; exists {
		t.Fatalf("endpoints must be removed: %#v", param)
	}
	if _, exists := param["insecureSkipVerify"]; exists {
		t.Fatalf("insecureSkipVerify must be translated: %#v", param)
	}
	if param["sslVerify"] != false || param["compression"] != false || param["batchSize"] != float64(500) {
		t.Fatalf("coerced options wrong: %#v", param)
	}
	if param["index"] != "events" {
		t.Fatalf("index = %#v", param["index"])
	}
	if param["scroll"] != "5m" {
		t.Fatalf("expected default scroll 5m, got %#v", param["scroll"])
	}
	searchArr, _ := param["search"].([]any)
	if len(searchArr) != 1 {
		t.Fatalf("search = %#v", param["search"])
	}
	s0, _ := searchArr[0].(map[string]any)
	query, ok := s0["query"].(map[string]any)
	if !ok {
		t.Fatalf("default query must be object, got %#v", s0["query"])
	}
	if _, ok := query["match_all"]; !ok {
		t.Fatalf("default query = %#v", query)
	}
}

func TestRenderESReaderParamScrollAndPITRules(t *testing.T) {
	// Explicit empty scroll disables the default.
	srcEmpty := &store.DataSource{
		ID:     "src-es",
		Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{"endpoints":["http://es:9200"],"options":{"scroll":""}}`),
	}
	col := &store.Collection{ID: "col-es", Name: "events", SourceID: "src-es", SourceTable: "events"}
	param, err := renderESJob(t, col, srcEmpty, nil)
	if err != nil {
		t.Fatalf("render empty scroll: %v", err)
	}
	if scroll, exists := param["scroll"]; !exists || scroll != "" {
		t.Fatalf("explicit empty scroll must be preserved, got %#v (exists=%v)", scroll, exists)
	}

	// PIT and scroll are mutually exclusive: no scroll default may be injected.
	srcPIT := &store.DataSource{
		ID:     "src-es",
		Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{"endpoint":"http://es:9200","pit":"1m"}`),
	}
	param, err = renderESJob(t, col, srcPIT, nil)
	if err != nil {
		t.Fatalf("render pit: %v", err)
	}
	if _, exists := param["scroll"]; exists {
		t.Fatalf("scroll must not be injected when pit is configured: %#v", param)
	}
	if param["pit"] != "1m" {
		t.Fatalf("pit = %#v", param["pit"])
	}
}

func TestRenderESReaderParamRejectsInvalidFilter(t *testing.T) {
	src := &store.DataSource{
		ID:     "src-es",
		Plugin: "elasticsearchreader",
		Config: json.RawMessage(`{"endpoint":"http://es:9200"}`),
	}
	col := &store.Collection{ID: "col-es", Name: "events", SourceID: "src-es", SourceTable: "events", Filter: `not-json`}
	if _, err := renderESJob(t, col, src, nil); err == nil || !strings.Contains(err.Error(), "elasticsearch filter") {
		t.Fatalf("expected filter parse error, got %v", err)
	}
	col.Filter = `["not","object"]`
	if _, err := renderESJob(t, col, src, nil); err == nil || !strings.Contains(err.Error(), "JSON object") {
		t.Fatalf("expected filter object error, got %v", err)
	}
}
