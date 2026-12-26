package greenplum

import (
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func TestRegistration(t *testing.T) {
	if _, err := spi.NewReader("greenplumreader"); err != nil {
		t.Fatalf("greenplumreader not registered: %v", err)
	}
	if _, err := spi.NewWriter("greenplumwriter"); err != nil {
		t.Fatalf("greenplumwriter not registered: %v", err)
	}
}

func TestBuildDSN(t *testing.T) {
	d := &Dialect{}

	tests := []struct {
		name     string
		jdbc     string
		user     string
		pass     string
		contains []string
	}{
		{
			name:     "jdbc postgresql",
			jdbc:     "jdbc:postgresql://10.0.0.1:5432/analytics?currentSchema=dw",
			user:     "gpadmin",
			pass:     "secret",
			contains: []string{"postgres://gpadmin:secret@10.0.0.1:5432/analytics", "search_path=dw", "sslmode=disable"},
		},
		{
			name:     "jdbc greenplum",
			jdbc:     "jdbc:greenplum://10.0.0.2:5432/warehouse?sslmode=require",
			user:     "gpuser",
			pass:     "pw",
			contains: []string{"postgres://gpuser:pw@10.0.0.2:5432/warehouse", "sslmode=require"},
		},
		{
			name:     "jdbc pivotal greenplum",
			jdbc:     "jdbc:pivotal:greenplum://10.0.0.3:5432;DatabaseName=mydb;currentSchema=public",
			user:     "gpadmin",
			pass:     "p@ss",
			contains: []string{"postgres://gpadmin:p%40ss@10.0.0.3:5432/mydb", "search_path=public", "sslmode=disable"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.BuildDSN(tc.jdbc, tc.user, tc.pass)
			if err != nil {
				t.Fatalf("BuildDSN failed: %v", err)
			}
			for _, sub := range tc.contains {
				if !strings.Contains(got, sub) {
					t.Errorf("DSN %q missing %q", got, sub)
				}
			}
		})
	}
}

func TestMapSQLTypeAndFastWrite(t *testing.T) {
	d := &Dialect{}

	cases := map[string]columnar.DataType{
		"INT8":                        columnar.TypeLong,
		"FLOAT8":                      columnar.TypeDouble,
		"BOOL":                        columnar.TypeBool,
		"DATE":                        columnar.TypeDate,
		"TIMESTAMP":                   columnar.TypeTimestamp,
		"TIMESTAMP WITHOUT TIME ZONE": columnar.TypeTimestamp,
		"TIMESTAMPTZ":                 columnar.TypeTimestampTZ,
		"TIMESTAMP WITH TIME ZONE":    columnar.TypeTimestampTZ,
		"BYTEA":                       columnar.TypeBytes,
		"NUMERIC":                     columnar.TypeString,
		"VARCHAR":                     columnar.TypeString,
	}
	for sqlType, want := range cases {
		if got := d.MapSQLType(sqlType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", sqlType, got, want)
		}
	}

	if !d.CanUseFastWrite([]string{"INT8", "TEXT", "TIMESTAMP"}) {
		t.Error("expected CanUseFastWrite=true for standard types")
	}
	if d.CanUseFastWrite([]string{"INT8", "TIMETZ"}) {
		t.Error("expected CanUseFastWrite=false for TIMETZ")
	}
	if d.CanUseFastWrite([]string{"1266"}) {
		t.Error("expected CanUseFastWrite=false for numeric OID")
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}

	sqlStr, err := d.BuildInsertSQL("dw.sales", []string{"id", "amount"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	want := `INSERT INTO "dw"."sales" ("id", "amount") VALUES ($1,$2),($3,$4)`
	if sqlStr != want {
		t.Errorf("got %q, want %q", sqlStr, want)
	}

	if _, err := d.BuildInsertSQL("dw.sales", []string{"id"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace}); err == nil {
		t.Error("expected error for writeMode=replace")
	}

	upsertSQL, err := d.BuildInsertSQL("dw.sales", []string{"id", "amount"}, 1, rdbms.WriteMode{
		Kind:       rdbms.WriteModeUpdate,
		UpdateKeys: []string{"id"},
	})
	if err != nil {
		t.Fatalf("upsert failed: %v", err)
	}
	wantUpsert := `INSERT INTO "dw"."sales" ("id", "amount") VALUES ($1,$2) ON CONFLICT ("id") DO UPDATE SET "amount"=EXCLUDED."amount"`
	if upsertSQL != wantUpsert {
		t.Errorf("got %q, want %q", upsertSQL, wantUpsert)
	}
}
