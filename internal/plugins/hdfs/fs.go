package hdfsplugin

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"os"
	osuser "os/user"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/colinmarc/hdfs/v2"

	"github.com/wgzhao/addax/internal/columnar"
)

// hdfsFS abstracts colinmarc/hdfs/v2 and local file:// filesystems behind one contract.
type hdfsFS interface {
	ReadDir(dir string) ([]os.FileInfo, error)
	Stat(p string) (os.FileInfo, error)
	MkdirAll(dir string, perm os.FileMode) error
	Remove(p string) error
	MoveToTrash(p string) (bool, error)
	Rename(oldPath, newPath string) error
	Open(p string) (io.ReadCloser, error)
	Create(p string) (io.WriteCloser, error)
	Close() error
}

const defaultTrashInterval = 10080 * time.Minute // 7 days, matching Java HdfsHelper.deleteFilesFromDir

type hdfsConnConfig struct {
	DefaultFS              string
	User                   string
	Addresses              []string
	UseDatanodeHostname    bool
	DataTransferProtection string
	TrashInterval          time.Duration
	HomeDirPrefix          string
	Kerberos               kerberosConfig
	IsLocal                bool
}

type hadoopXMLConfig struct {
	Properties []struct {
		Name  string `xml:"name"`
		Value string `xml:"value"`
	} `xml:"property"`
}

func loadHadoopProps(hdfsSitePath string, hadoopConfig map[string]string) (map[string]string, error) {
	props := make(map[string]string)
	if p := strings.TrimSpace(hdfsSitePath); p != "" {
		raw, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("read hdfsSitePath %q: %w", p, err)
		}
		var doc hadoopXMLConfig
		if err := xml.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("parse hdfsSitePath %q: %w", p, err)
		}
		for _, prop := range doc.Properties {
			k := strings.TrimSpace(prop.Name)
			if k != "" {
				props[k] = strings.TrimSpace(prop.Value)
			}
		}
	}
	for k, v := range hadoopConfig {
		k = strings.TrimSpace(k)
		if k != "" {
			props[k] = strings.TrimSpace(v)
		}
	}
	return props, nil
}

func resolveHANamenodes(nameservice string, props map[string]string) []string {
	nnList := props["dfs.ha.namenodes."+nameservice]
	if nnList == "" {
		return nil
	}
	var addrs []string
	for _, nn := range strings.Split(nnList, ",") {
		nn = strings.TrimSpace(nn)
		if nn == "" {
			continue
		}
		if addr := strings.TrimSpace(props["dfs.namenode.rpc-address."+nameservice+"."+nn]); addr != "" {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func parseHDFSConfig(defaultFS, user, hdfsSitePath string, hadoopConfig map[string]string) (hdfsConnConfig, error) {
	dfs := strings.TrimSpace(defaultFS)
	if dfs == "" {
		return hdfsConnConfig{}, fmt.Errorf("defaultFS is required")
	}
	u := strings.TrimSpace(user)
	if u == "" {
		u = strings.TrimSpace(os.Getenv("HADOOP_USER_NAME"))
	}
	if u == "" {
		if cur, err := osuser.Current(); err == nil {
			u = strings.TrimSpace(cur.Username)
		}
	}
	if u == "" {
		u = strings.TrimSpace(os.Getenv("USER"))
	}

	if strings.HasPrefix(strings.ToLower(dfs), "file://") {
		return hdfsConnConfig{DefaultFS: dfs, User: u, IsLocal: true}, nil
	}

	props, err := loadHadoopProps(hdfsSitePath, hadoopConfig)
	if err != nil {
		return hdfsConnConfig{}, err
	}
	useDNHost := strings.EqualFold(props["dfs.client.use.datanode.hostname"], "true")
	dtp := strings.TrimSpace(props["dfs.data.transfer.protection"])
	spn := resolveServicePrincipal("", props)
	homeDirPrefix := strings.TrimSpace(props["dfs.user.home.dir.prefix"])
	trashInterval := defaultTrashInterval
	if raw := strings.TrimSpace(props["fs.trash.interval"]); raw != "" {
		minutes, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return hdfsConnConfig{}, fmt.Errorf("invalid fs.trash.interval %q: %w", raw, err)
		}
		if minutes > 0 {
			trashInterval = time.Duration(minutes * float64(time.Minute))
		}
	}

	if strings.Contains(dfs, "://") {
		parsed, err := url.Parse(dfs)
		if err != nil {
			return hdfsConnConfig{}, fmt.Errorf("invalid defaultFS %q: %w", dfs, err)
		}
		if strings.ToLower(parsed.Scheme) != "hdfs" {
			return hdfsConnConfig{}, fmt.Errorf("unsupported defaultFS scheme %q (supported: hdfs, file)", parsed.Scheme)
		}
		host := parsed.Host
		if host == "" {
			return hdfsConnConfig{}, fmt.Errorf("defaultFS %q missing namenode host", dfs)
		}
		if !strings.Contains(host, ":") {
			if haAddrs := resolveHANamenodes(host, props); len(haAddrs) > 0 {
				return hdfsConnConfig{
					DefaultFS:              dfs,
					User:                   u,
					Addresses:              haAddrs,
					UseDatanodeHostname:    useDNHost,
					DataTransferProtection: dtp,
					TrashInterval:          trashInterval,
					HomeDirPrefix:          homeDirPrefix,
					Kerberos:               kerberosConfig{ServicePrincipal: spn},
				}, nil
			}
			host += ":8020"
		}
		return hdfsConnConfig{
			DefaultFS:              dfs,
			User:                   u,
			Addresses:              []string{host},
			UseDatanodeHostname:    useDNHost,
			DataTransferProtection: dtp,
			TrashInterval:          trashInterval,
			HomeDirPrefix:          homeDirPrefix,
			Kerberos:               kerberosConfig{ServicePrincipal: spn},
		}, nil
	}

	// Bare host:port list (comma-separated for HA NameNodes).
	parts := strings.Split(dfs, ",")
	addrs := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			addrs = append(addrs, p)
		}
	}
	if len(addrs) == 0 {
		return hdfsConnConfig{}, fmt.Errorf("invalid defaultFS %q", dfs)
	}
	return hdfsConnConfig{
		DefaultFS:              dfs,
		User:                   u,
		Addresses:              addrs,
		UseDatanodeHostname:    useDNHost,
		DataTransferProtection: dtp,
		TrashInterval:          trashInterval,
		HomeDirPrefix:          homeDirPrefix,
		Kerberos:               kerberosConfig{ServicePrincipal: spn},
	}, nil
}

func openHDFS(cfg hdfsConnConfig) (hdfsFS, error) {
	if cfg.IsLocal {
		return &localHDFS{}, nil
	}
	trashInterval := cfg.TrashInterval
	if trashInterval <= 0 {
		trashInterval = defaultTrashInterval
	}
	opts := hdfs.ClientOptions{
		Addresses:              cfg.Addresses,
		User:                   cfg.User,
		UseDatanodeHostname:    cfg.UseDatanodeHostname,
		DataTransferProtection: cfg.DataTransferProtection,
		TrashInterval:          trashInterval,
		HomeDirPrefix:          cfg.HomeDirPrefix,
	}
	if cfg.Kerberos.Enabled {
		krbCl, err := cfg.Kerberos.buildClient()
		if err != nil {
			return nil, fmt.Errorf("hdfs kerberos auth: %w", err)
		}
		opts.User = "" // KerberosClient overrides User in wgzhao/hdfs
		opts.KerberosClient = krbCl
		spn := cfg.Kerberos.ServicePrincipal
		if spn == "" {
			spn = "nn/_HOST"
		}
		opts.KerberosServicePrincipleName = spn
	}
	client, err := hdfs.NewClient(opts)
	if err != nil {
		if opts.KerberosClient != nil {
			opts.KerberosClient.Destroy()
		}
		return nil, fmt.Errorf("connect hdfs %v: %w", cfg.Addresses, err)
	}
	return &remoteHDFS{
		client:        client,
		trashInterval: trashInterval,
	}, nil
}

type remoteHDFS struct {
	client        *hdfs.Client
	trashInterval time.Duration
	trashPolicy   *hdfs.TrashPolicy
}

func (r *remoteHDFS) ReadDir(dir string) ([]os.FileInfo, error) { return r.client.ReadDir(dir) }
func (r *remoteHDFS) Stat(p string) (os.FileInfo, error)        { return r.client.Stat(p) }
func (r *remoteHDFS) MkdirAll(dir string, perm os.FileMode) error {
	return r.client.MkdirAll(dir, perm)
}
func (r *remoteHDFS) Remove(p string) error { return r.client.RemoveAll(p) }

// MoveToTrash delegates to hdfs-go's TrashPolicy (initialized once per client
// with UseServerDefaults so a non-zero namenode fs.trash.interval wins over
// the local default).
func (r *remoteHDFS) MoveToTrash(p string) (bool, error) {
	if r.trashPolicy == nil {
		policy, err := r.client.NewTrashPolicy(hdfs.TrashOptions{
			Interval:          r.trashInterval,
			UseServerDefaults: true,
		})
		if err != nil {
			return false, err
		}
		r.trashPolicy = policy
	}
	return r.trashPolicy.MoveToTrash(p)
}

func (r *remoteHDFS) Rename(oldPath, newPath string) error {
	return r.client.Rename(oldPath, newPath)
}
func (r *remoteHDFS) Open(p string) (io.ReadCloser, error) { return r.client.Open(p) }
func (r *remoteHDFS) Create(p string) (io.WriteCloser, error) {
	return r.client.Create(p)
}
func (r *remoteHDFS) Close() error { return r.client.Close() }

type localHDFS struct{}

func (l *localHDFS) ReadDir(dir string) ([]os.FileInfo, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	infos := make([]os.FileInfo, 0, len(entries))
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			return nil, err
		}
		infos = append(infos, info)
	}
	return infos, nil
}
func (l *localHDFS) Stat(p string) (os.FileInfo, error)          { return os.Stat(p) }
func (l *localHDFS) MkdirAll(dir string, perm os.FileMode) error { return os.MkdirAll(dir, perm) }
func (l *localHDFS) Remove(p string) error                       { return os.RemoveAll(p) }
func (l *localHDFS) MoveToTrash(_ string) (bool, error)          { return false, nil }
func (l *localHDFS) Rename(oldPath, newPath string) error        { return os.Rename(oldPath, newPath) }
func (l *localHDFS) Open(p string) (io.ReadCloser, error)        { return os.Open(p) }
func (l *localHDFS) Create(p string) (io.WriteCloser, error)     { return os.Create(p) }
func (l *localHDFS) Close() error                                { return nil }
func (l *localHDFS) join(a, b string) string                     { return filepath.Join(a, b) }
func joinHDFSPath(isLocal bool, elem ...string) string {
	if isLocal {
		return filepath.Join(elem...)
	}
	return path.Join(elem...)
}

func validateFileType(ft string) (string, error) {
	norm := strings.ToUpper(strings.TrimSpace(ft))
	if norm == "" {
		return "TEXT", nil
	}
	switch norm {
	case "TEXT", "CSV", "PARQUET", "ORC":
		return norm, nil
	default:
		return "", fmt.Errorf("unsupported fileType %q in pure-Go HDFS plugin (supported: TEXT, CSV, PARQUET, ORC)", ft)
	}
}

func parseStringOrSlice(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		if strings.TrimSpace(s) == "" {
			return nil, nil
		}
		return []string{s}, nil
	}
	var list []string
	if err := json.Unmarshal(trimmed, &list); err != nil {
		return nil, err
	}
	return list, nil
}

func parseColumnType(t string) (columnar.DataType, error) {
	norm := strings.ToLower(strings.TrimSpace(t))
	if idx := strings.IndexByte(norm, '('); idx > 0 {
		norm = norm[:idx]
	}
	switch norm {
	case "", "string", "varchar", "char", "text":
		return columnar.TypeString, nil
	case "long", "int", "integer", "bigint", "smallint", "tinyint", "int64":
		return columnar.TypeLong, nil
	case "double", "float", "float64", "decimal", "numeric":
		return columnar.TypeDouble, nil
	case "bool", "boolean":
		return columnar.TypeBool, nil
	case "date":
		return columnar.TypeDate, nil
	case "timestamp", "datetime":
		return columnar.TypeTimestamp, nil
	case "timestamptz":
		return columnar.TypeTimestampTZ, nil
	case "bytes", "binary":
		return columnar.TypeBytes, nil
	default:
		return columnar.ParseDataType(norm)
	}
}

func appendParsedValue(cv *columnar.ColumnVector, raw, dateLayout, nullFormat string, hasNullFormat bool) error {
	if hasNullFormat && raw == nullFormat {
		cv.AppendNull()
		return nil
	}
	if !hasNullFormat && raw == "" && cv.Type != columnar.TypeString && cv.Type != columnar.TypeBytes {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(raw)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(raw))
	case columnar.TypeLong:
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return err
		}
		cv.AppendInt64(v)
	case columnar.TypeDouble:
		v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(v)
	case columnar.TypeBool:
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "true", "1", "t", "y", "yes":
			cv.AppendBool(true)
		case "false", "0", "f", "n", "no":
			cv.AppendBool(false)
		default:
			return fmt.Errorf("invalid bool %q", raw)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		us, err := parseTimeMicros(strings.TrimSpace(raw), dateLayout)
		if err != nil {
			return err
		}
		cv.AppendInt64(us)
	}
	return nil
}

func parseTimeMicros(s, layout string) (int64, error) {
	if layout != "" {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	for _, l := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"2006/01/02 15:04:05",
		"2006/01/02",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/time value %q", s)
}

func javaDateFormatToGo(fmtStr string) string {
	switch strings.TrimSpace(fmtStr) {
	case "", "yyyy-MM-dd HH:mm:ss":
		return "2006-01-02 15:04:05"
	case "yyyy-MM-dd":
		return "2006-01-02"
	case "yyyy/MM/dd HH:mm:ss":
		return "2006/01/02 15:04:05"
	case "yyyy/MM/dd":
		return "2006/01/02"
	case "yyyyMMdd":
		return "20060102"
	default:
		r := strings.NewReplacer(
			"yyyy", "2006",
			"MM", "01",
			"dd", "02",
			"HH", "15",
			"mm", "04",
			"ss", "05",
			"SSS", "000",
		)
		return r.Replace(fmtStr)
	}
}

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return string(trimmed)
}
