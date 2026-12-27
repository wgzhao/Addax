package hdfsplugin

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	intro := &Introspector{}
	spi.RegisterIntrospector(intro, "hdfsreader", "hdfswriter")
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "hdfsreader",
		Kind:         "reader",
		Family:       "hdfs",
		Capabilities: []string{"introspect", "kerberos", "ha"},
		Params:       hdfsReaderParams(),
	})
	spi.RegisterDescriptor(spi.PluginDescriptor{
		Name:         "hdfswriter",
		Kind:         "writer",
		Family:       "hdfs",
		Capabilities: []string{"introspect", "kerberos", "ha"},
		Params:       hdfsWriterParams(),
	})
}

// Introspector implements spi.Introspector for HDFS and local file:// paths,
// reusing the plugin's HA NameNode and Kerberos configuration.
type Introspector struct {
	openFS func(hdfsConnConfig) (hdfsFS, error)
}

func (i *Introspector) open(rawParam json.RawMessage) (hdfsFS, *readerRawParam, error) {
	var p readerRawParam
	if len(strings.TrimSpace(string(rawParam))) > 0 {
		if err := json.Unmarshal(rawParam, &p); err != nil {
			return nil, nil, fmt.Errorf("parse hdfs inspect parameter: %w", err)
		}
	}
	user := p.Username
	if user == "" {
		user = p.HadoopUser
	}
	cfg, err := parseHDFSConfig(p.DefaultFS, user, p.HdfsSitePath, p.HadoopConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("hdfs introspect: %w", err)
	}
	if p.HaveKerberos.Bool() {
		cfg.Kerberos.Enabled = true
		cfg.Kerberos.KeytabPath = p.KerberosKeytabFilePath
		cfg.Kerberos.Principal = p.KerberosPrincipal
		cfg.Kerberos.Krb5ConfPath = p.KerberosKrb5ConfPath
		cfg.Kerberos.CCachePath = p.KerberosCCachePath
		if strings.TrimSpace(p.KerberosServicePrincipal) != "" {
			cfg.Kerberos.ServicePrincipal = resolveServicePrincipal(p.KerberosServicePrincipal, nil)
		}
		if err := cfg.Kerberos.validate(); err != nil {
			return nil, nil, fmt.Errorf("hdfs introspect: %w", err)
		}
	}
	opener := i.openFS
	if opener == nil {
		opener = openHDFS
	}
	fs, err := opener(cfg)
	if err != nil {
		return nil, nil, err
	}
	return fs, &p, nil
}

func resolveBasePath(p *readerRawParam) string {
	if p != nil && len(strings.TrimSpace(string(p.Path))) > 0 {
		if paths, err := parseStringOrSlice(p.Path); err == nil && len(paths) > 0 {
			if s := strings.TrimSpace(paths[0]); s != "" {
				return s
			}
		}
	}
	return "/"
}

func (i *Introspector) TestConnection(_ context.Context, rawParam json.RawMessage) error {
	fs, p, err := i.open(rawParam)
	if err != nil {
		return err
	}
	defer fs.Close()

	target := resolveBasePath(p)
	if _, err := fs.Stat(target); err != nil {
		return fmt.Errorf("hdfs stat %q: %w", target, err)
	}
	return nil
}

// ListSchemas lists immediate subdirectories under the configured base path (or "/").
func (i *Introspector) ListSchemas(_ context.Context, rawParam json.RawMessage) ([]string, error) {
	fs, p, err := i.open(rawParam)
	if err != nil {
		return nil, err
	}
	defer fs.Close()

	base := resolveBasePath(p)
	entries, err := fs.ReadDir(base)
	if err != nil {
		return nil, fmt.Errorf("hdfs list dir %q: %w", base, err)
	}
	var dirs []string
	for _, e := range entries {
		if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			dirs = append(dirs, path.Join(base, e.Name()))
		}
	}
	sort.Strings(dirs)
	return dirs, nil
}

// ListTables lists entries (files and subdirectories) inside the given HDFS directory path.
func (i *Introspector) ListTables(_ context.Context, rawParam json.RawMessage, schema string) ([]spi.TableBrief, error) {
	fs, p, err := i.open(rawParam)
	if err != nil {
		return nil, err
	}
	defer fs.Close()

	dir := strings.TrimSpace(schema)
	if dir == "" {
		dir = resolveBasePath(p)
	}
	entries, err := fs.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("hdfs list %q: %w", dir, err)
	}
	sort.Slice(entries, func(a, b int) bool {
		return entries[a].Name() < entries[b].Name()
	})

	out := make([]spi.TableBrief, 0, len(entries))
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".") {
			continue
		}
		typ := "FILE"
		if e.IsDir() {
			typ = "DIR"
		}
		out = append(out, spi.TableBrief{
			Schema: dir,
			Name:   e.Name(),
			Type:   typ,
		})
	}
	return out, nil
}

// DescribeTable inspects an HDFS file or directory. For text/csv files it peeks
// the first line to infer column names or count.
func (i *Introspector) DescribeTable(_ context.Context, rawParam json.RawMessage, schema, table string) (*spi.TableMetadata, error) {
	table = strings.TrimSpace(table)
	schema = strings.TrimSpace(schema)
	if table == "" && schema == "" {
		return nil, fmt.Errorf("hdfs describe: path (schema/table) is required")
	}

	fs, p, err := i.open(rawParam)
	if err != nil {
		return nil, err
	}
	defer fs.Close()

	target := table
	if schema != "" && !strings.HasPrefix(table, "/") {
		target = path.Join(schema, table)
	}
	if target == "" {
		target = schema
	}

	info, err := fs.Stat(target)
	if err != nil {
		return nil, fmt.Errorf("hdfs stat %q: %w", target, err)
	}

	meta := &spi.TableMetadata{
		Schema: schema,
		Name:   table,
		Type:   "FILE",
	}

	sampleFile := target
	if info.IsDir() {
		meta.Type = "DIR"
		entries, err := fs.ReadDir(target)
		if err != nil {
			return nil, fmt.Errorf("hdfs readdir %q: %w", target, err)
		}
		sampleFile = ""
		for _, e := range entries {
			if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") && !strings.HasPrefix(e.Name(), "_") {
				sampleFile = path.Join(target, e.Name())
				break
			}
		}
		meta.Comment = fmt.Sprintf("entries=%d", len(entries))
	} else {
		meta.Comment = fmt.Sprintf("size=%d", info.Size())
	}

	if sampleFile != "" {
		lower := strings.ToLower(sampleFile)
		fileType := strings.ToLower(strings.TrimSpace(p.FileType))
		if fileType == "" {
			switch {
			case strings.HasSuffix(lower, ".parquet"):
				fileType = "parquet"
			case strings.HasSuffix(lower, ".orc"):
				fileType = "orc"
			case strings.HasSuffix(lower, ".csv"):
				fileType = "csv"
			default:
				fileType = "text"
			}
		}
		if fileType == "csv" || fileType == "text" {
			if cols, err := peekDelimitedColumns(fs, sampleFile, p.FieldDelimiter, p.SkipHeader.Bool() || fileType == "csv"); err == nil && len(cols) > 0 {
				meta.Columns = cols
			}
		}
	}
	return meta, nil
}

func peekDelimitedColumns(fs hdfsFS, filePath, delimiter string, useHeader bool) ([]spi.ColumnMetadata, error) {
	rc, err := fs.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer rc.Close()

	sc := bufio.NewScanner(rc)
	if !sc.Scan() {
		return nil, sc.Err()
	}
	line := sc.Text()
	if strings.TrimSpace(line) == "" {
		return nil, nil
	}

	delim := ','
	if len(delimiter) > 0 {
		delim = rune(delimiter[0])
	}
	cr := csv.NewReader(strings.NewReader(line))
	cr.Comma = delim
	cr.LazyQuotes = true
	fields, err := cr.Read()
	if err != nil {
		fields = strings.Split(line, string(delim))
	}

	cols := make([]spi.ColumnMetadata, 0, len(fields))
	for idx, f := range fields {
		name := fmt.Sprintf("col_%d", idx)
		if useHeader {
			if trimmed := strings.TrimSpace(f); trimmed != "" {
				name = trimmed
			}
		}
		cols = append(cols, spi.ColumnMetadata{
			Name:          name,
			RawType:       "string",
			CanonicalType: "string",
			Nullable:      true,
		})
	}
	return cols, nil
}

func hdfsReaderParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "defaultFS", Type: "string", Required: true, Description: "HDFS NameNode URI (hdfs://host:8020, hdfs://nameservice, or file:///)"},
		{Name: "path", Type: "string", Required: true, Description: "HDFS file or directory path"},
		{Name: "fileType", Type: "string", Default: "text", Description: "File format: text, csv, orc, parquet"},
		{Name: "fieldDelimiter", Type: "string", Default: ",", Description: "Field delimiter for text/csv files"},
		{Name: "skipHeader", Type: "bool", Default: false, Description: "Skip first header line"},
		{Name: "haveKerberos", Type: "bool", Default: false, Description: "Enable Kerberos authentication"},
		{Name: "kerberosPrincipal", Type: "string", Description: "Kerberos principal"},
		{Name: "kerberosKeytabFilePath", Type: "string", Description: "Path to Kerberos keytab file"},
		{Name: "hdfsSitePath", Type: "string", Description: "Path to hdfs-site.xml for HA NameNode resolution"},
		{Name: "hadoopConfig", Type: "object", Description: "Inline Hadoop configuration properties"},
	}
}

func hdfsWriterParams() []spi.ParamSpec {
	return []spi.ParamSpec{
		{Name: "defaultFS", Type: "string", Required: true, Description: "HDFS NameNode URI"},
		{Name: "path", Type: "string", Required: true, Description: "Target HDFS directory path"},
		{Name: "fileName", Type: "string", Required: true, Description: "Output file name prefix"},
		{Name: "fileType", Type: "string", Default: "text", Description: "Output format: text, csv, orc, parquet"},
		{Name: "writeMode", Type: "string", Default: "append", Description: "Write mode: append, nonConflict, truncate"},
		{Name: "compress", Type: "string", Description: "Compression codec (gzip, snappy, zstd, none)"},
		{Name: "column", Type: "array", Required: true, Description: "Target column definitions"},
		{Name: "haveKerberos", Type: "bool", Default: false, Description: "Enable Kerberos authentication"},
		{Name: "kerberosPrincipal", Type: "string", Description: "Kerberos principal"},
		{Name: "kerberosKeytabFilePath", Type: "string", Description: "Path to Kerberos keytab file"},
	}
}
