package doris

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/wgzhao/addax/internal/plugins/mysql"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	d := &Dialect{}
	spi.RegisterReader("dorisreader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("doriswriter", func() spi.Writer {
		return NewWriter()
	})
	rdbms.RegisterPluginMetadata("dorisreader", "doriswriter", "olap", d)
}

// Dialect implements rdbms.Dialect for Apache Doris using its MySQL-compatible
// FE query port (default 9030).
type Dialect struct {
	mysql.Dialect
}

func (d *Dialect) Name() string { return "doris" }

// BuildDSN converts a Doris JDBC URL (jdbc:doris:// or jdbc:mysql://) into a
// go-sql-driver/mysql DSN, defaulting to port 9030 when omitted.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	normalized, err := normalizeDorisJDBCURL(jdbcURL, "jdbc:doris://", "9030")
	if err != nil {
		return "", err
	}
	return d.Dialect.BuildDSN(normalized, username, password)
}

func normalizeDorisJDBCURL(jdbcURL, prefix, defaultPort string) (string, error) {
	trimmed := strings.TrimSpace(jdbcURL)
	lower := strings.ToLower(trimmed)
	if strings.HasPrefix(lower, prefix) {
		trimmed = "jdbc:mysql://" + trimmed[len(prefix):]
	} else if !strings.HasPrefix(lower, "jdbc:mysql://") {
		return trimmed, nil
	}

	rawURL := "mysql://" + trimmed[len("jdbc:mysql://"):]
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse doris jdbcUrl %q: %w", jdbcURL, err)
	}
	if u.Host == "" {
		u.Host = "127.0.0.1:" + defaultPort
	} else if !strings.Contains(u.Host, ":") {
		u.Host += ":" + defaultPort
	}
	return "jdbc:" + u.String(), nil
}
