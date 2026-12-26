package mysql

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	mysqldrv "github.com/go-sql-driver/mysql"

	"github.com/wgzhao/addax/go-engine/internal/columnar"
	"github.com/wgzhao/addax/go-engine/internal/plugin"
	"github.com/wgzhao/addax/go-engine/internal/plugins/rdbms"
)

func init() {
	d := &Dialect{}
	plugin.RegisterReader("mysqlreader", func() plugin.Reader {
		return rdbms.NewReader(d)
	})
	plugin.RegisterWriter("mysqlwriter", func() plugin.Writer {
		return rdbms.NewWriter(d)
	})
}

type Dialect struct{}

func (d *Dialect) Name() string        { return "mysql" }
func (d *Dialect) DriverName() string  { return "mysql" }
func (d *Dialect) MaxBindParams() int  { return 65535 }
func (d *Dialect) Placeholder(_ int) string { return "?" }

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, "`")
}

func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	switch {
	case strings.Contains(t, "TIMESTAMP"):
		// MySQL TIMESTAMP stores a UTC instant converted via session time_zone.
		return columnar.TypeTimestampTZ
	case strings.Contains(t, "DATETIME"):
		// MySQL DATETIME is a timezone-naive wall-clock value.
		return columnar.TypeTimestamp
	default:
		return rdbms.DefaultMapSQLType(dbType)
	}
}

// BuildDSN converts a standard Addax JDBC URL (jdbc:mysql://host:port/db?...)
// into a go-sql-driver/mysql DSN while enabling client-side interpolation for
// high-throughput multi-row inserts.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	if !strings.HasPrefix(strings.ToLower(trimmed), "jdbc:mysql://") {
		// Allow passing a raw go-sql-driver DSN directly.
		return trimmed, nil
	}

	rawURL := "mysql://" + trimmed[len("jdbc:mysql://"):]
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse mysql jdbcUrl %q: %w", jdbcURL, err)
	}

	host := u.Host
	if host == "" {
		host = "127.0.0.1:3306"
	} else if !strings.Contains(host, ":") {
		host += ":3306"
	}

	cfg := mysqldrv.NewConfig()
	cfg.User = username
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = host
	cfg.DBName = strings.TrimPrefix(u.Path, "/")
	cfg.ParseTime = true
	cfg.InterpolateParams = true
	cfg.MultiStatements = true
	// Pin both driver Loc and MySQL session time_zone to UTC by default so host
	// TZ (e.g. Asia/Shanghai) never shifts DATETIME or TIMESTAMP instants.
	cfg.Loc = time.UTC
	cfg.Params = map[string]string{
		"charset":   "utf8mb4",
		"time_zone": "'+00:00'",
	}

	q := u.Query()
	if ssl := strings.ToLower(q.Get("useSSL")); ssl == "false" {
		cfg.TLSConfig = "false"
	} else if ssl == "true" {
		cfg.TLSConfig = "skip-verify"
	}
	if tz := q.Get("serverTimezone"); tz != "" {
		if loc, err := loadTimezone(tz); err == nil {
			cfg.Loc = loc
			_, offsetSec := time.Now().In(loc).Zone()
			sign := "+"
			if offsetSec < 0 {
				sign = "-"
				offsetSec = -offsetSec
			}
			cfg.Params["time_zone"] = fmt.Sprintf("'%s%02d:%02d'", sign, offsetSec/3600, (offsetSec%3600)/60)
		}
	}
	if cs := q.Get("characterEncoding"); cs != "" {
		cfg.Params["charset"] = strings.ReplaceAll(strings.ToLower(cs), "-", "")
	}

	return cfg.FormatDSN(), nil
}

func (d *Dialect) BuildInsertSQL(table string, cols []string, rowCount int, mode rdbms.WriteMode) (string, error) {
	quotedTable := d.QuoteIdent(table)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = d.QuoteIdent(c)
	}

	verb := "INSERT INTO"
	if mode.Kind == rdbms.WriteModeReplace {
		verb = "REPLACE INTO"
	}

	var sb strings.Builder
	sb.Grow(len(quotedTable) + len(cols)*16 + rowCount*(len(cols)*2+4) + 64)
	sb.WriteString(verb)
	sb.WriteByte(' ')
	sb.WriteString(quotedTable)
	sb.WriteString(" (")
	sb.WriteString(strings.Join(quotedCols, ", "))
	sb.WriteString(") VALUES ")

	rowPlaceholder := "(" + strings.Repeat("?,", len(cols)-1) + "?)"
	for i := range rowCount {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(rowPlaceholder)
	}

	if mode.Kind == rdbms.WriteModeUpdate {
		skipKeys := make(map[string]struct{}, len(mode.UpdateKeys))
		for _, k := range mode.UpdateKeys {
			skipKeys[strings.ToLower(strings.Trim(k, "` "))] = struct{}{}
		}
		updates := make([]string, 0, len(cols))
		for i, c := range cols {
			if _, isKey := skipKeys[strings.ToLower(strings.Trim(c, "` "))]; isKey {
				continue
			}
			qc := quotedCols[i]
			updates = append(updates, fmt.Sprintf("%s=VALUES(%s)", qc, qc))
		}
		// Fallback to updating all columns if all columns were listed as keys.
		if len(updates) == 0 {
			for _, qc := range quotedCols {
				updates = append(updates, fmt.Sprintf("%s=VALUES(%s)", qc, qc))
			}
		}
		sb.WriteString(" ON DUPLICATE KEY UPDATE ")
		sb.WriteString(strings.Join(updates, ", "))
	}

	return sb.String(), nil
}

func loadTimezone(tz string) (*time.Location, error) {
	if loc, err := time.LoadLocation(tz); err == nil {
		return loc, nil
	}
	upper := strings.ToUpper(strings.TrimSpace(tz))
	if strings.HasPrefix(upper, "GMT+") || strings.HasPrefix(upper, "UTC+") {
		var hrs int
		if _, err := fmt.Sscanf(upper[4:], "%d", &hrs); err == nil {
			return time.FixedZone(upper, hrs*3600), nil
		}
	}
	if strings.HasPrefix(upper, "GMT-") || strings.HasPrefix(upper, "UTC-") {
		var hrs int
		if _, err := fmt.Sscanf(upper[4:], "%d", &hrs); err == nil {
			return time.FixedZone(upper, -hrs*3600), nil
		}
	}
	return nil, fmt.Errorf("unknown timezone %q", tz)
}
