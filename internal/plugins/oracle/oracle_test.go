package oracle

import (
	"strings"
	"testing"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func TestRegistration(t *testing.T) {
	if _, err := spi.NewReader("oraclereader"); err != nil {
		t.Fatalf("oraclereader not registered: %v", err)
	}
	if _, err := spi.NewWriter("oraclewriter"); err != nil {
		t.Fatalf("oraclewriter not registered: %v", err)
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
			name:     "thin service name with double slash",
			jdbc:     "jdbc:oracle:thin:@//10.0.0.10:1521/FREEPDB1",
			user:     "system",
			pass:     "oracle",
			contains: []string{"oracle://system:oracle@10.0.0.10:1521/FREEPDB1"},
		},
		{
			name:     "thin service name without double slash",
			jdbc:     "jdbc:oracle:thin:@10.0.0.10:1521/ORCLPDB1",
			user:     "scott",
			pass:     "tiger",
			contains: []string{"oracle://scott:tiger@10.0.0.10:1521/ORCLPDB1"},
		},
		{
			name:     "thin sid format",
			jdbc:     "jdbc:oracle:thin:@10.0.0.10:1521:ORCL",
			user:     "scott",
			pass:     "tiger",
			contains: []string{"oracle://scott:tiger@10.0.0.10:1521/", "SID=ORCL"},
		},
		{
			name:     "thin tns descriptor",
			jdbc:     "jdbc:oracle:thin:@(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=10.0.0.10)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=ORCL)))",
			user:     "scott",
			pass:     "tiger",
			contains: []string{"oracle://scott:tiger@", "connStr="},
		},
		{
			name:     "inline credentials",
			jdbc:     "jdbc:oracle:thin:appuser/apppass@//db.local:1521/XEPDB1",
			user:     "",
			pass:     "",
			contains: []string{"oracle://appuser:apppass@db.local:1521/XEPDB1"},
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

func TestMapSQLType(t *testing.T) {
	d := &Dialect{}
	cases := map[string]columnar.DataType{
		"INTEGER":                        columnar.TypeLong,
		"BINARY_FLOAT":                   columnar.TypeDouble,
		"BINARY_DOUBLE":                  columnar.TypeDouble,
		"DATE":                           columnar.TypeTimestamp,
		"TIMESTAMP":                      columnar.TypeTimestamp,
		"TIMESTAMP(6)":                   columnar.TypeTimestamp,
		"TIMESTAMP WITH TIME ZONE":       columnar.TypeTimestampTZ,
		"TIMESTAMP WITH LOCAL TIME ZONE": columnar.TypeTimestampTZ,
		"RAW":                            columnar.TypeBytes,
		"BLOB":                           columnar.TypeBytes,
		"NUMBER":                         columnar.TypeString,
		"NUMBER(1)":                      columnar.TypeLong,
		"NUMBER(10,0)":                   columnar.TypeLong,
		"NUMBER(18,0)":                   columnar.TypeLong,
		"NUMBER(19,0)":                   columnar.TypeString,
		"NUMBER(10,2)":                   columnar.TypeString,
		"NUMBER(10,-2)":                  columnar.TypeString,
		"NUMBER(*,0)":                    columnar.TypeString,
		"VARCHAR2":                       columnar.TypeString,
		"CLOB":                           columnar.TypeString,
	}
	for sqlType, want := range cases {
		if got := d.MapSQLType(sqlType); got != want {
			t.Errorf("MapSQLType(%q) = %v, want %v", sqlType, got, want)
		}
	}
}

func TestMapOracleTypeWithPrecision(t *testing.T) {
	cases := []struct {
		name  string
		prec  int64
		scale int64
		hasPS bool
		want  columnar.DataType
	}{
		{"no_ps", 0, 0, false, columnar.TypeString},
		{"unqualified_number", 0, 0, true, columnar.TypeString},
		{"float_number", 0, -127, true, columnar.TypeString},
		{"number_1_0", 1, 0, true, columnar.TypeLong},
		{"number_10_0", 10, 0, true, columnar.TypeLong},
		{"number_18_0", 18, 0, true, columnar.TypeLong},
		{"number_19_0", 19, 0, true, columnar.TypeString},
		{"number_10_2", 10, 2, true, columnar.TypeString},
		{"number_10_neg2", 10, -2, true, columnar.TypeString},
	}
	for _, tc := range cases {
		if got := mapOracleTypeWithPrecision("NUMBER", tc.prec, tc.scale, tc.hasPS); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestBuildInsertSQL(t *testing.T) {
	d := &Dialect{}

	single, err := d.BuildInsertSQL("HR.EMPLOYEES", []string{"ID", "NAME"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("single insert failed: %v", err)
	}
	wantSingle := `INSERT INTO "HR"."EMPLOYEES" ("ID", "NAME") VALUES (:1, :2)`
	if single != wantSingle {
		t.Errorf("got %q, want %q", single, wantSingle)
	}

	multi, err := d.BuildInsertSQL("HR.EMPLOYEES", []string{"ID", "NAME"}, 2, rdbms.WriteMode{Kind: rdbms.WriteModeInsert})
	if err != nil {
		t.Fatalf("multi insert failed: %v", err)
	}
	wantMulti := `INSERT ALL INTO "HR"."EMPLOYEES" ("ID", "NAME") VALUES (:1, :2) INTO "HR"."EMPLOYEES" ("ID", "NAME") VALUES (:3, :4) SELECT 1 FROM DUAL`
	if multi != wantMulti {
		t.Errorf("got %q, want %q", multi, wantMulti)
	}

	if _, err := d.BuildInsertSQL("HR.EMPLOYEES", []string{"ID"}, 1, rdbms.WriteMode{Kind: rdbms.WriteModeReplace}); err == nil {
		t.Error("expected error for writeMode=replace")
	}

	merge, err := d.BuildInsertSQL("HR.EMPLOYEES", []string{"ID", "NAME"}, 2, rdbms.WriteMode{
		Kind:       rdbms.WriteModeUpdate,
		UpdateKeys: []string{"id"},
	})
	if err != nil {
		t.Fatalf("merge failed: %v", err)
	}
	wantMerge := `MERGE INTO "HR"."EMPLOYEES" tgt USING (SELECT :1 AS "ID", :2 AS "NAME" FROM DUAL UNION ALL SELECT :3, :4 FROM DUAL) src ON (tgt."ID" = src."ID") WHEN MATCHED THEN UPDATE SET tgt."NAME" = src."NAME" WHEN NOT MATCHED THEN INSERT ("ID", "NAME") VALUES (src."ID", src."NAME")`
	if merge != wantMerge {
		t.Errorf("got:\n%s\nwant:\n%s", merge, wantMerge)
	}
}
