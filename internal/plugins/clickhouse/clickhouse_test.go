package clickhouse

import (
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
)

func TestBuildDSN(t *testing.T) {
	d := &Dialect{}

	tests := []struct {
		name     string
		jdbc     string
		user     string
		pass     string
		wantPart []string
	}{
		{
			name:     "jdbc http default port",
			jdbc:     "jdbc:clickhouse://127.0.0.1/addax_e2e",
			user:     "addax",
			pass:     "pw",
			wantPart: []string{"http://addax:pw@127.0.0.1:8123/addax_e2e"},
		},
		{
			name:     "jdbc custom http port",
			jdbc:     "jdbc:clickhouse://127.0.0.1:18123/addax_e2e",
			user:     "addax",
			pass:     "addax_pw",
			wantPart: []string{"http://addax:addax_pw@127.0.0.1:18123/addax_e2e"},
		},
		{
			name:     "jdbc https explicit",
			jdbc:     "jdbc:clickhouse:https://ch.internal:8443/prod",
			user:     "u",
			pass:     "p",
			wantPart: []string{"https://u:p@ch.internal:8443/prod"},
		},
		{
			name:     "jdbc native port 9000",
			jdbc:     "jdbc:clickhouse://10.0.0.1:9000/default",
			user:     "default",
			pass:     "",
			wantPart: []string{"clickhouse://default:@10.0.0.1:9000/default"},
		},
		{
			name:     "native clickhouse scheme",
			jdbc:     "clickhouse://10.0.0.2:9000/analytics",
			user:     "u",
			pass:     "p",
			wantPart: []string{"clickhouse://u:p@10.0.0.2:9000/analytics"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := d.BuildDSN(tc.jdbc, tc.user, tc.pass)
			if err != nil {
				t.Fatalf("BuildDSN(%q) error: %v", tc.jdbc, err)
			}
			for _, part := range tc.wantPart {
				if !strings.Contains(got, part) {
					t.Fatalf("BuildDSN(%q) = %q, want substring %q", tc.jdbc, got, part)
				}
			}
		})
	}
}

func TestMapSQLType(t *testing.T) {
	d := &Dialect{}
	cases := map[string]columnar.DataType{
		"Int64":                            columnar.TypeLong,
		"Nullable(UInt32)":                 columnar.TypeLong,
		"Float64":                          columnar.TypeDouble,
		"Nullable(Bool)":                   columnar.TypeBool,
		"Nullable(Date)":                   columnar.TypeDate,
		"Date32":                           columnar.TypeDate,
		"DateTime":                         columnar.TypeTimestamp,
		"Nullable(DateTime('UTC'))":        columnar.TypeTimestampTZ,
		"DateTime64(3)":                    columnar.TypeTimestamp,
		"DateTime64(6, 'Asia/Shanghai')":   columnar.TypeTimestampTZ,
		"Nullable(Decimal(10, 2))":         columnar.TypeString,
		"LowCardinality(Nullable(String))": columnar.TypeString,
		"UUID":                             columnar.TypeString,
	}

	for dbType, want := range cases {
		if got := d.MapSQLType(dbType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", dbType, got, want)
		}
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}
	sqlStr, err := d.BuildInsertSQL("e2e_src", []string{"id", "name"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("BuildInsertSQL: %v", err)
	}
	want := "INSERT INTO `e2e_src` (`id`, `name`) VALUES (?,?),(?,?)"
	if sqlStr != want {
		t.Fatalf("got %q, want %q", sqlStr, want)
	}

	if _, err := d.BuildInsertSQL("e2e_src", []string{"id"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace}); err == nil {
		t.Fatalf("expected error for unsupported writeMode=replace")
	}
}
