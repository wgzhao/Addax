package mysql

import (
	"testing"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"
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
