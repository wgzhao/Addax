package mysql

import (
	"testing"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"

	"github.com/wgzhao/addax/internal/columnar"
)

func TestBuildDSNServerTimezone(t *testing.T) {
	d := &Dialect{}
	cases := []string{
		"jdbc:mysql://127.0.0.1:3306/test?useSSL=false&serverTimezone=GMT%2B8",
		"jdbc:mysql://127.0.0.1:3306/test?useSSL=false&serverTimezone=Asia/Shanghai",
		"jdbc:mysql://127.0.0.1:3306/test?useSSL=false&serverTimezone=UTC-5&characterEncoding=utf-8",
	}
	for _, jdbcURL := range cases {
		dsn, err := d.BuildDSN(jdbcURL, "root", "pass")
		if err != nil {
			t.Fatalf("BuildDSN(%q) error: %v", jdbcURL, err)
		}
		parsed, err := mysqldrv.ParseDSN(dsn)
		if err != nil {
			t.Fatalf("ParseDSN(%q) failed for %q: %v", dsn, jdbcURL, err)
		}
		if parsed.Loc != time.UTC {
			t.Errorf("expected Loc=UTC for %q, got %v", jdbcURL, parsed.Loc)
		}
		if got := parsed.Params["time_zone"]; got != "'+00:00'" {
			t.Errorf("expected time_zone='+00:00' for %q, got %q", jdbcURL, got)
		}
	}
}

func TestMapSQLTypeAndColumnDecoder(t *testing.T) {
	d := &Dialect{}
	typeCases := []struct {
		dbType string
		want   columnar.DataType
	}{
		{"TINYINT", columnar.TypeLong},
		{"UNSIGNED TINYINT", columnar.TypeLong},
		{"SMALLINT", columnar.TypeLong},
		{"UNSIGNED SMALLINT", columnar.TypeLong},
		{"MEDIUMINT", columnar.TypeLong},
		{"UNSIGNED MEDIUMINT", columnar.TypeLong},
		{"INT", columnar.TypeLong},
		{"UNSIGNED INT", columnar.TypeLong},
		{"BIGINT", columnar.TypeLong},
		{"UNSIGNED BIGINT", columnar.TypeString},
		{"BIGINT UNSIGNED", columnar.TypeString},
		{"DECIMAL", columnar.TypeString},
		{"DATETIME", columnar.TypeTimestamp},
		{"TIMESTAMP", columnar.TypeTimestampTZ},
		{"DATE", columnar.TypeDate},
		{"TIME", columnar.TypeString},
		{"JSON", columnar.TypeString},
		{"GEOMETRY", columnar.TypeString},
		{"POINT", columnar.TypeString},
		{"LINESTRING", columnar.TypeString},
		{"POLYGON", columnar.TypeString},
	}
	for _, tc := range typeCases {
		if got := d.MapSQLType(tc.dbType); got != tc.want {
			t.Errorf("MapSQLType(%q) = %v, want %v", tc.dbType, got, tc.want)
		}
	}

	spatial := []string{
		"GEOMETRY", "POINT", "LINESTRING", "POLYGON",
		"MULTIPOINT", "MULTILINESTRING", "MULTIPOLYGON", "GEOMETRYCOLLECTION",
		"geometry",
	}
	for _, s := range spatial {
		if d.ColumnDecoder(s) == nil {
			t.Errorf("expected non-nil ColumnDecoder for %q", s)
		}
	}
	for _, s := range []string{"INT", "VARCHAR", "BLOB", "LONGTEXT", "JSON", "DATETIME"} {
		if d.ColumnDecoder(s) != nil {
			t.Errorf("expected nil ColumnDecoder for %q", s)
		}
	}
}
