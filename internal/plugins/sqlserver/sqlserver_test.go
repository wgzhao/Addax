package sqlserver

import (
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func TestRegistration(t *testing.T) {
	if _, err := spi.NewReader("sqlserverreader"); err != nil {
		t.Fatalf("sqlserverreader not registered: %v", err)
	}
	if _, err := spi.NewWriter("sqlserverwriter"); err != nil {
		t.Fatalf("sqlserverwriter not registered: %v", err)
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
			name:     "standard microsoft jdbc",
			jdbc:     "jdbc:sqlserver://127.0.0.1:1433;databaseName=addax_e2e;encrypt=false;trustServerCertificate=true",
			user:     "sa",
			pass:     "Strong!Pass",
			contains: []string{"sqlserver://sa:Strong%21Pass@127.0.0.1:1433", "database=addax_e2e", "encrypt=disable", "TrustServerCertificate=true"},
		},
		{
			name:     "default port and encrypt",
			jdbc:     "jdbc:sqlserver://db.local;DatabaseName=erp",
			user:     "app",
			pass:     "pw",
			contains: []string{"sqlserver://app:pw@db.local:1433", "database=erp", "encrypt=disable"},
		},
		{
			name:     "named instance",
			jdbc:     `jdbc:sqlserver://myhost\SQLEXPRESS;databaseName=sales`,
			user:     "sa",
			pass:     "pw",
			contains: []string{"sqlserver://sa:pw@myhost/SQLEXPRESS", "database=sales"},
		},
		{
			name:     "jtds jdbc",
			jdbc:     "jdbc:jtds:sqlserver://10.0.0.5:1433/legacy_db",
			user:     "sa",
			pass:     "pw",
			contains: []string{"sqlserver://sa:pw@10.0.0.5:1433", "database=legacy_db"},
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

func TestQuoteIdent(t *testing.T) {
	d := &Dialect{}
	if got := d.QuoteIdent("dbo.orders"); got != "[dbo].[orders]" {
		t.Errorf("got %q, want [dbo].[orders]", got)
	}
	if got := d.QuoteIdent("[dbo].[orders]"); got != "[dbo].[orders]" {
		t.Errorf("got %q, want [dbo].[orders]", got)
	}
	if got := d.QuoteIdent("*"); got != "*" {
		t.Errorf("got %q, want *", got)
	}
}

func TestMapSQLType(t *testing.T) {
	d := &Dialect{}
	cases := map[string]columnar.DataType{
		"BIGINT":           columnar.TypeLong,
		"INT":              columnar.TypeLong,
		"TINYINT":          columnar.TypeLong,
		"FLOAT":            columnar.TypeDouble,
		"REAL":             columnar.TypeDouble,
		"BIT":              columnar.TypeBool,
		"DATE":             columnar.TypeDate,
		"DATETIME":         columnar.TypeTimestamp,
		"DATETIME2":        columnar.TypeTimestamp,
		"SMALLDATETIME":    columnar.TypeTimestamp,
		"DATETIMEOFFSET":   columnar.TypeTimestampTZ,
		"ROWVERSION":       columnar.TypeBytes,
		"TIMESTAMP":        columnar.TypeBytes,
		"VARBINARY":        columnar.TypeBytes,
		"DECIMAL":          columnar.TypeString,
		"MONEY":            columnar.TypeString,
		"NVARCHAR":         columnar.TypeString,
		"UNIQUEIDENTIFIER": columnar.TypeString,
	}
	for sqlType, want := range cases {
		if got := d.MapSQLType(sqlType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", sqlType, got, want)
		}
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}

	ins, err := d.BuildInsertSQL("dbo.items", []string{"id", "name"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("insert failed: %v", err)
	}
	wantIns := "INSERT INTO [dbo].[items] ([id], [name]) VALUES (@p1,@p2),(@p3,@p4)"
	if ins != wantIns {
		t.Errorf("got %q, want %q", ins, wantIns)
	}

	if _, err := d.BuildInsertSQL("dbo.items", []string{"id"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace}); err == nil {
		t.Error("expected error for writeMode=replace")
	}

	merge, err := d.BuildInsertSQL("dbo.items", []string{"id", "name"}, 2, rdbms.WriteMode{
		Kind:       rdbms.WriteModeUpdate,
		UpdateKeys: []string{"id"},
	})
	if err != nil {
		t.Fatalf("merge failed: %v", err)
	}
	wantMerge := "MERGE INTO [dbo].[items] AS _t USING (VALUES (@p1,@p2),(@p3,@p4)) AS _s ([id], [name]) ON (_t.[id] = _s.[id]) WHEN MATCHED THEN UPDATE SET _t.[name] = _s.[name] WHEN NOT MATCHED THEN INSERT ([id], [name]) VALUES (_s.[id], _s.[name]);"
	if merge != wantMerge {
		t.Errorf("got:\n%s\nwant:\n%s", merge, wantMerge)
	}
}
