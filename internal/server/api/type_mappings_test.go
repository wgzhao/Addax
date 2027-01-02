package api

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/wgzhao/addax/internal/server/scheduler"
	"github.com/wgzhao/addax/internal/server/store"
	"github.com/wgzhao/addax/internal/spi"
)

func TestMapTargetTypeWithDict2011(t *testing.T) {
	dict := map[string]string{
		"int":             "bigint",
		"varchar":         "string",
		"decimal":         "decimal",
		"money":           "decimal(19,4)",
		"bigint":          "bigint",
		"bigint unsigned": "decimal(20,0)",
	}

	cases := []struct {
		name    string
		col     spi.ColumnMetadata
		dialect string
		want    string
	}{
		{
			name:    "exact match widens int to bigint for hive",
			col:     spi.ColumnMetadata{Name: "id", RawType: "INT", CanonicalType: "INT"},
			dialect: "hive",
			want:    "BIGINT",
		},
		{
			name:    "qualified raw type falls back to base type",
			col:     spi.ColumnMetadata{Name: "code", RawType: "varchar(64)", CanonicalType: "STRING"},
			dialect: "hdfs",
			want:    "STRING",
		},
		{
			name:    "bare decimal expands with source precision and scale",
			col:     spi.ColumnMetadata{Name: "amt", RawType: "decimal(12,2)", CanonicalType: "DECIMAL", Precision: 12, Scale: 2},
			dialect: "hive",
			want:    "DECIMAL(12,2)",
		},
		{
			name:    "explicit precision in dict is preserved verbatim",
			col:     spi.ColumnMetadata{Name: "fee", RawType: "money", CanonicalType: "DECIMAL", Precision: 10, Scale: 2},
			dialect: "hive",
			want:    "DECIMAL(19,4)",
		},
		{
			name:    "unmatched type falls back to built-in hive mapping",
			col:     spi.ColumnMetadata{Name: "flag", RawType: "boolean", CanonicalType: "BOOL"},
			dialect: "hive",
			want:    "BOOLEAN",
		},
		{
			name:    "non-hive dialects ignore dict 2011",
			col:     spi.ColumnMetadata{Name: "id", RawType: "int", CanonicalType: "INT"},
			dialect: "mysql",
			want:    "INT",
		},
		{
			name:    "bigint unsigned maps to decimal(20,0) for hive",
			col:     spi.ColumnMetadata{Name: "u64", RawType: "bigint unsigned", CanonicalType: "string"},
			dialect: "hive",
			want:    "DECIMAL(20,0)",
		},
		{
			name:    "mysql 5.7 bigint(20) unsigned matches bigint unsigned entry",
			col:     spi.ColumnMetadata{Name: "u64", RawType: "bigint(20) unsigned", CanonicalType: "string"},
			dialect: "hive",
			want:    "DECIMAL(20,0)",
		},
		{
			name:    "postgresql ignores dict 2011",
			col:     spi.ColumnMetadata{Name: "id", RawType: "int", CanonicalType: "INT"},
			dialect: "postgresql",
			want:    "INTEGER",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MapTargetTypeWithDict(tc.col, tc.dialect, dict); got != tc.want {
				t.Fatalf("MapTargetTypeWithDict(%+v, %s) = %q, want %q", tc.col, tc.dialect, got, tc.want)
			}
		})
	}

	// Stripping display width must not drop trailing modifiers and fall back to bare "bigint".
	if got := MapTargetTypeWithDict(
		spi.ColumnMetadata{Name: "u64", RawType: "bigint(20) unsigned", CanonicalType: "string"},
		"hive",
		map[string]string{"bigint": "bigint"},
	); got != "STRING" {
		t.Fatalf("expected fallback to STRING without matching unsigned entry, got %q", got)
	}
}

func TestTypeMappingsCRUDAndCacheInvalidation(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "type-map.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test"})

	// 1. Validation errors.
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/type-mappings", "", map[string]any{
		"sourceType": "", "targetType": "string",
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty sourceType, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/type-mappings", "", map[string]any{
		"sourceType": "jsonb", "targetType": "",
	}); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty targetType, got %d", rec.Code)
	}

	// 2. Fresh store ships with default dict 2011 mappings; duplicate create returns 409.
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/type-mappings", "", map[string]any{
		"sourceType": "int", "targetType": "string",
	}); rec.Code != http.StatusConflict {
		t.Fatalf("expected 409 for existing default sourceType int, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/type-mappings", "", map[string]any{
		"sourceType": "jsonb", "targetType": "string", "remark": "custom jsonb",
	}); rec.Code != http.StatusCreated {
		t.Fatalf("create jsonb failed: %d %s", rec.Code, rec.Body.String())
	}

	ctx := context.Background()
	col := &store.Collection{ID: "col-1", SourceTable: "orders"}
	meta := &spi.TableMetadata{
		Columns: []spi.ColumnMetadata{{Name: "cnt", RawType: "int", CanonicalType: "INT"}},
	}
	// Default seeded mapping widens int -> BIGINT for hive.
	mappings, _ := DiffSourceSchemaWithDict(col, nil, meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(mappings) != 1 || mappings[0].TargetType != "BIGINT" {
		t.Fatalf("expected BIGINT from seeded dict 2011, got %+v", mappings)
	}

	// 3. Update via /type-mappings invalidates cache immediately.
	if rec := doJSONReq(t, srv, http.MethodPut, "/api/v1/type-mappings/int", "", map[string]any{
		"targetType": "string", "remark": "force string",
	}); rec.Code != http.StatusOK {
		t.Fatalf("update failed: %d %s", rec.Code, rec.Body.String())
	}
	mappings, _ = DiffSourceSchemaWithDict(col, nil, meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(mappings) != 1 || mappings[0].TargetType != "STRING" {
		t.Fatalf("expected cache invalidation to reflect STRING, got %+v", mappings)
	}

	// 4. Editing via legacy /dicts/2011/items/{key} also invalidates cache.
	if rec := doJSONReq(t, srv, http.MethodPut, "/api/v1/dicts/2011/items/int", "", map[string]any{
		"itemValue": "decimal(18,0)",
	}); rec.Code != http.StatusOK {
		t.Fatalf("dict item upsert failed: %d %s", rec.Code, rec.Body.String())
	}
	mappings, _ = DiffSourceSchemaWithDict(col, nil, meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(mappings) != 1 || mappings[0].TargetType != "DECIMAL(18,0)" {
		t.Fatalf("expected dict endpoint edit to invalidate cache, got %+v", mappings)
	}

	// 5. Missing update/delete return 404; valid delete falls back to built-in INT.
	if rec := doJSONReq(t, srv, http.MethodPut, "/api/v1/type-mappings/missing", "", map[string]any{
		"targetType": "string",
	}); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on missing update, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodDelete, "/api/v1/type-mappings/int", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("delete failed: %d %s", rec.Code, rec.Body.String())
	}
	mappings, _ = DiffSourceSchemaWithDict(col, nil, meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(mappings) != 1 || mappings[0].TargetType != "INT" {
		t.Fatalf("expected fallback to built-in INT after delete, got %+v", mappings)
	}

	// 6. Refreshing a managed Hive collection with unchanged source type must
	// pick up dict 2011 changes; EXTERNAL Hive and non-Hive preserve old.TargetType.
	u64Meta := &spi.TableMetadata{
		Columns: []spi.ColumnMetadata{{Name: "test_bigint_unsigned", RawType: "bigint unsigned", CanonicalType: "string"}},
	}
	prevBigint := []store.ColumnMapping{{
		CollectionID: col.ID,
		OrdinalNo:    1,
		SourceColumn: "test_bigint_unsigned",
		TargetColumn: "test_bigint_unsigned",
		SourceType:   "bigint unsigned",
		TargetType:   "BIGINT",
		SourceActive: true,
	}}
	if rec := doJSONReq(t, srv, http.MethodPut, "/api/v1/type-mappings/bigint%20unsigned", "", map[string]any{
		"targetType": "decimal(20,0)",
	}); rec.Code != http.StatusOK {
		t.Fatalf("update bigint unsigned failed: %d %s", rec.Code, rec.Body.String())
	}
	refreshed, _ := DiffSourceSchemaWithDict(col, prevBigint, u64Meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(refreshed) != 1 || refreshed[0].TargetType != "DECIMAL(20,0)" {
		t.Fatalf("expected managed hive refresh to update TargetType to DECIMAL(20,0), got %+v", refreshed)
	}
	extCol := &store.Collection{ID: "col-ext", SourceTable: "orders", SchemaMode: store.SchemaModeExternal}
	extRefreshed, _ := DiffSourceSchemaWithDict(extCol, prevBigint, u64Meta, "hive", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(extRefreshed) != 1 || extRefreshed[0].TargetType != "BIGINT" {
		t.Fatalf("expected external hive refresh to keep existing TargetType BIGINT, got %+v", extRefreshed)
	}
	mysqlRefreshed, _ := DiffSourceSchemaWithDict(col, prevBigint, u64Meta, "mysql", srv.getHiveTypeMapping(ctx), time.Now().UnixMilli())
	if len(mysqlRefreshed) != 1 || mysqlRefreshed[0].TargetType != "BIGINT" {
		t.Fatalf("expected mysql refresh to keep existing TargetType BIGINT, got %+v", mysqlRefreshed)
	}

	// List returns JSON envelope without deleted int, with created jsonb.
	listRec := doJSONReq(t, srv, http.MethodGet, "/api/v1/type-mappings", "", nil)
	if listRec.Code != http.StatusOK {
		t.Fatalf("list failed: %d %s", listRec.Code, listRec.Body.String())
	}
	var listResp struct {
		Mappings []TypeMappingDTO `json:"mappings"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listResp.Mappings) != 39 {
		t.Fatalf("expected 39 mappings (39 default - int + jsonb), got %d", len(listResp.Mappings))
	}
	for _, m := range listResp.Mappings {
		if m.SourceType == "int" {
			t.Fatalf("deleted mapping int must not appear in list")
		}
	}
}

func TestTypeMappingsWriteRequiresAdmin(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "type-map-auth.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	ctx := context.Background()
	hash, _ := HashPassword("StrongPass!1")
	now := time.Now().UnixMilli()
	_ = st.CreateUser(ctx, &store.User{ID: "u-op", Username: "op", PasswordHash: hash, Role: store.RoleUser, Enabled: true, CreatedAt: now, UpdatedAt: now})

	sched := scheduler.New(st, "", nil)
	defer sched.Close()
	srv := NewServer(st, sched, Options{Version: "test", AuthEnabled: true, JWTSecret: "type-map-secret"})
	tok, _, _ := srv.jwt.Sign("u-op", "op", store.RoleUser)

	if rec := doJSONReq(t, srv, http.MethodGet, "/api/v1/type-mappings", tok, nil); rec.Code != http.StatusOK {
		t.Fatalf("non-admin read expected 200, got %d", rec.Code)
	}
	if rec := doJSONReq(t, srv, http.MethodPost, "/api/v1/type-mappings", tok, map[string]any{
		"sourceType": "jsonb", "targetType": "string",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("non-admin create expected 403, got %d", rec.Code)
	}
}
