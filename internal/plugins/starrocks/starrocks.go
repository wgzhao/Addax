package starrocks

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
	spi.RegisterReader("starrocksreader", func() spi.Reader {
		return rdbms.NewReader(d)
	})
	spi.RegisterWriter("starrockswriter", func() spi.Writer {
		return NewWriter()
	})
	rdbms.RegisterPluginMetadata("starrocksreader", "starrockswriter", "olap", d)
}

// Dialect implements rdbms.Dialect for StarRocks using its MySQL-compatible
// FE query port (default 9030).
type Dialect struct {
	mysql.Dialect
}

func (d *Dialect) Name() string { return "starrocks" }

// BuildDSN converts a StarRocks JDBC URL (jdbc:starrocks:// or jdbc:mysql://)
// into a go-sql-driver/mysql DSN, defaulting to port 9030 when omitted.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	normalized, err := normalizeStarRocksJDBCURL(jdbcURL, "jdbc:starrocks://", "9030")
	if err != nil {
		return "", err
	}
	return d.Dialect.BuildDSN(normalized, username, password)
}

func normalizeStarRocksJDBCURL(jdbcURL, prefix, defaultPort string) (string, error) {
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
		return "", fmt.Errorf("parse starrocks jdbcUrl %q: %w", jdbcURL, err)
	}
	if u.Host == "" {
		u.Host = "127.0.0.1:" + defaultPort
	} else if !strings.Contains(u.Host, ":") {
		u.Host += ":" + defaultPort
	}
	return "jdbc:" + u.String(), nil
}
