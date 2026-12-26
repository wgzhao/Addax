package rdbms

import (
	"strings"
	"testing"
)

func TestChooseBestCandidate(t *testing.T) {
	tests := []struct {
		name string
		in   []pkCandidate
		want string
	}{
		{name: "empty", in: nil, want: ""},
		{name: "single string pk", in: []pkCandidate{{column: "code", colType: "VARCHAR", keyType: "PRI"}}, want: "code"},
		{
			name: "numeric unique preferred over text pk",
			in: []pkCandidate{
				{column: "uuid", colType: "VARCHAR(36)", keyType: "PRI"},
				{column: "seq_id", colType: "BIGINT", keyType: "UNI"},
			},
			want: "seq_id",
		},
		{
			name: "integer pk preferred over decimal unique",
			in: []pkCandidate{
				{column: "amount_key", colType: "DECIMAL(18,0)", keyType: "UNI"},
				{column: "id", colType: "INT", keyType: "PRI"},
			},
			want: "id",
		},
		{
			name: "pri preferred over uni for same numeric rank",
			in: []pkCandidate{
				{column: "alt_id", colType: "BIGINT", keyType: "UNI"},
				{column: "id", colType: "BIGINT", keyType: "PRI"},
			},
			want: "id",
		},
		{
			name: "fallback to first non-numeric candidate",
			in: []pkCandidate{
				{column: "pk_code", colType: "VARCHAR", keyType: "PRI"},
				{column: "uni_code", colType: "VARCHAR", keyType: "UNI"},
			},
			want: "pk_code",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := chooseBestCandidate(tc.in)
			if got.column != tc.want {
				t.Fatalf("chooseBestCandidate() = %q, want %q", got.column, tc.want)
			}
		})
	}
}

func TestBuildPrimaryKeyQueryDialects(t *testing.T) {
	dialects := []struct {
		dialect string
		table   string
		must    string
	}{
		{"mysql", "ods.orders", "INFORMATION_SCHEMA.STATISTICS"},
		{"postgresql", "public.orders", "pg_constraint"},
		{"sqlserver", "dbo.orders", "INFORMATION_SCHEMA.TABLE_CONSTRAINTS"},
		{"oracle", `hr."MixedTable"`, `acc.table_name = 'MixedTable'`},
		{"oracle", "orders", `acc.table_name = 'ORDERS'`},
		{"sqlite", "orders", "pragma_table_info"},
		{"clickhouse", "dw.orders", "system.columns"},
	}

	for _, tc := range dialects {
		schema, tbl, quoted := splitSchemaAndTable(tc.table)
		q := buildPrimaryKeyQuery(tc.dialect, schema, tbl, quoted, "appuser")
		if !strings.Contains(q, tc.must) {
			t.Fatalf("dialect %s query missing %q:\n%s", tc.dialect, tc.must, q)
		}
	}
}
