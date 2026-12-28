package hive

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	hivego "github.com/wgzhao/hive-go"
	_ "github.com/wgzhao/hive-go/driver"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/plugins/rdbms"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("hivereader", func() spi.Reader {
		return NewReader()
	})
	rdbms.RegisterPluginMetadata("hivereader", "", "olap", &Dialect{})
}

// Dialect implements rdbms.Dialect for Apache HiveServer2 via github.com/wgzhao/hive-go.
type Dialect struct {
	FetchSize int
}

func (d *Dialect) Name() string             { return "hive" }
func (d *Dialect) DriverName() string       { return "hive" }
func (d *Dialect) MaxBindParams() int       { return 65535 }
func (d *Dialect) Placeholder(_ int) string { return "?" }

func (d *Dialect) QuoteIdent(ident string) string {
	return rdbms.QuoteQualified(ident, "`")
}

// MapSQLType maps HiveServer2 column type names to canonical Addax columnar types.
func (d *Dialect) MapSQLType(dbType string) columnar.DataType {
	t := strings.ToUpper(strings.TrimSpace(dbType))
	base := t
	if idx := strings.IndexByte(t, '('); idx > 0 {
		base = strings.TrimSpace(t[:idx])
	}
	switch {
	case base == "TINYINT" || base == "SMALLINT" || base == "INT" || base == "INTEGER" || base == "BIGINT":
		return columnar.TypeLong
	case base == "FLOAT" || base == "DOUBLE":
		return columnar.TypeDouble
	case base == "BOOLEAN" || base == "BOOL":
		return columnar.TypeBool
	case base == "DATE":
		return columnar.TypeDate
	case strings.Contains(t, "LOCAL TIME ZONE") || base == "TIMESTAMPLOCALTZ":
		return columnar.TypeTimestampTZ
	case base == "TIMESTAMP":
		return columnar.TypeTimestamp
	case base == "BINARY":
		return columnar.TypeBytes
	default:
		// DECIMAL, STRING, VARCHAR, CHAR, ARRAY, MAP, STRUCT, INTERVAL preserve exact text.
		return columnar.TypeString
	}
}

// BuildDSN normalizes an Addax Hive JDBC URL (jdbc:hive2://... or hive2://...)
// and validates it with hive-go's ParseDSN.
func (d *Dialect) BuildDSN(jdbcURL, username, password string) (string, error) {
	raw := strings.TrimSpace(jdbcURL)
	if raw == "" {
		return "", fmt.Errorf("hive jdbcUrl is empty")
	}

	// Validate the base URL first so unsupported options (e.g. principal/ZooKeeper) fail fast.
	cfg, err := hivego.ParseDSN(raw)
	if err != nil {
		return "", fmt.Errorf("parse hive jdbcUrl %q: %w", jdbcURL, err)
	}

	params := make([]string, 0, 3)
	if username != "" && cfg.Username == "" {
		params = append(params, "user="+url.QueryEscape(username))
	}
	if password != "" && cfg.Password == "" {
		params = append(params, "password="+url.QueryEscape(password))
	}
	if d.FetchSize > 0 && cfg.FetchSize == 0 {
		params = append(params, "fetchSize="+strconv.Itoa(d.FetchSize))
	}

	if len(params) == 0 {
		return raw, nil
	}
	sep := "?"
	if strings.Contains(raw, "?") {
		sep = "&"
	}
	dsn := raw + sep + strings.Join(params, "&")
	if _, err := hivego.ParseDSN(dsn); err != nil {
		return "", fmt.Errorf("validate hive dsn: %w", err)
	}
	return dsn, nil
}

func (d *Dialect) BuildInsertSQL(_ string, _ []string, _ int, _ rdbms.WriteMode) (string, error) {
	return "", fmt.Errorf("hive dialect is read-only")
}

type hiveReaderParam struct {
	rdbms.ReaderParam
	JDBCURL                rdbms.StringList `json:"jdbcUrl"`
	Table                  rdbms.StringList `json:"table"`
	QuerySQL               rdbms.StringList `json:"querySql"`
	HaveKerberos           config.FlexBool  `json:"haveKerberos"`
	KerberosKeytabFilePath string           `json:"kerberosKeytabFilePath"`
	KerberosPrincipal      string           `json:"kerberosPrincipal"`
}

// Reader wraps rdbms.Reader with Hive-specific parameter validation and fetchSize propagation.
type Reader struct {
	inner              *rdbms.Reader
	defaultSplitFactor int
	logger             spi.Logger
}

func NewReader() *Reader {
	return &Reader{}
}

func (r *Reader) SetLogger(l spi.Logger) {
	if l != nil {
		r.logger = l
		if r.inner != nil {
			r.inner.SetLogger(l)
		}
	}
}

func (r *Reader) SetDefaultSplitFactor(factor int) {
	if factor > 0 {
		r.defaultSplitFactor = factor
		if r.inner != nil {
			r.inner.SetDefaultSplitFactor(factor)
		}
	}
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p hiveReaderParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse hive reader parameter: %w", err)
	}
	if bool(p.HaveKerberos) || strings.TrimSpace(p.KerberosPrincipal) != "" || strings.TrimSpace(p.KerberosKeytabFilePath) != "" {
		return fmt.Errorf("hivereader: Kerberos authentication is not supported by pure-Go hive-go driver")
	}

	// Support top-level jdbcUrl/table/querySql as well as standard connection block.
	if len(p.Connection) == 0 && len(p.JDBCURL) > 0 {
		p.Connection = rdbms.ConnectionList{{
			JDBCURL:  p.JDBCURL,
			Table:    p.Table,
			QuerySQL: p.QuerySQL,
		}}
	}

	normalized, err := json.Marshal(p.ReaderParam)
	if err != nil {
		return fmt.Errorf("marshal normalized hive reader parameter: %w", err)
	}

	d := &Dialect{FetchSize: p.FetchSize}
	r.inner = rdbms.NewReader(d)
	if r.logger != nil {
		r.inner.SetLogger(r.logger)
	}
	if r.defaultSplitFactor > 0 {
		r.inner.SetDefaultSplitFactor(r.defaultSplitFactor)
	}
	return r.inner.Init(normalized)
}

func (r *Reader) Schema() *columnar.Schema {
	return r.inner.Schema()
}

func (r *Reader) Plan(concurrency int) ([]spi.Split, error) {
	return r.inner.Plan(concurrency)
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	split spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	return r.inner.ReadSplit(ctx, split, pool, sink)
}

func (r *Reader) Close() error {
	if r.inner != nil {
		return r.inner.Close()
	}
	return nil
}
