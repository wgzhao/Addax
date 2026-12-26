package ftpplugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jlaffaye/ftp"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"github.com/wgzhao/addax/internal/columnar"
)

type connConfig struct {
	Protocol       string
	Host           string
	Port           int
	Username       string
	Password       string
	PrivateKeyPath string
	Timeout        time.Duration
}

type remoteEntry struct {
	Name  string
	IsDir bool
}

// remoteFS abstracts FTP and SFTP operations behind a minimal file-transfer contract.
type remoteFS interface {
	List(dir string) ([]remoteEntry, error)
	Stat(remotePath string) (isDir bool, exists bool, err error)
	MkdirAll(dir string) error
	Remove(remotePath string) error
	Rename(oldPath, newPath string) error
	Open(remotePath string) (io.ReadCloser, error)
	Upload(remotePath string, r io.Reader) error
	Close() error
}

func dialRemoteFS(cfg connConfig) (remoteFS, error) {
	switch cfg.Protocol {
	case "sftp":
		return dialSFTP(cfg)
	case "ftp":
		return dialFTP(cfg)
	default:
		return nil, fmt.Errorf("unsupported protocol %q (supported: ftp, sftp)", cfg.Protocol)
	}
}

type ftpRemoteFS struct {
	conn *ftp.ServerConn
}

func dialFTP(cfg connConfig) (remoteFS, error) {
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	c, err := ftp.Dial(addr, ftp.DialWithTimeout(cfg.Timeout))
	if err != nil {
		return nil, fmt.Errorf("dial ftp %s: %w", addr, err)
	}
	user := cfg.Username
	if user == "" {
		user = "anonymous"
	}
	if err := c.Login(user, cfg.Password); err != nil {
		_ = c.Quit()
		return nil, fmt.Errorf("ftp login %s: %w", addr, err)
	}
	return &ftpRemoteFS{conn: c}, nil
}

func (f *ftpRemoteFS) List(dir string) ([]remoteEntry, error) {
	entries, err := f.conn.List(dir)
	if err != nil {
		return nil, err
	}
	out := make([]remoteEntry, 0, len(entries))
	for _, e := range entries {
		if e.Name == "." || e.Name == ".." {
			continue
		}
		out = append(out, remoteEntry{
			Name:  e.Name,
			IsDir: e.Type == ftp.EntryTypeFolder,
		})
	}
	return out, nil
}

func (f *ftpRemoteFS) Stat(remotePath string) (bool, bool, error) {
	if _, err := f.conn.FileSize(remotePath); err == nil {
		return false, true, nil
	}
	if entries, err := f.conn.List(remotePath); err == nil && len(entries) >= 0 {
		return true, true, nil
	}
	return false, false, nil
}

func (f *ftpRemoteFS) MkdirAll(dir string) error {
	clean := path.Clean(dir)
	if clean == "/" || clean == "." {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(clean, "/"), "/")
	cur := ""
	if strings.HasPrefix(clean, "/") {
		cur = "/"
	}
	for _, p := range parts {
		if p == "" {
			continue
		}
		cur = path.Join(cur, p)
		_ = f.conn.MakeDir(cur)
	}
	return nil
}

func (f *ftpRemoteFS) Remove(remotePath string) error {
	return f.conn.Delete(remotePath)
}

func (f *ftpRemoteFS) Rename(oldPath, newPath string) error {
	return f.conn.Rename(oldPath, newPath)
}

func (f *ftpRemoteFS) Open(remotePath string) (io.ReadCloser, error) {
	return f.conn.Retr(remotePath)
}

func (f *ftpRemoteFS) Upload(remotePath string, r io.Reader) error {
	return f.conn.Stor(remotePath, r)
}

func (f *ftpRemoteFS) Close() error {
	return f.conn.Quit()
}

type sftpRemoteFS struct {
	sshConn *ssh.Client
	client  *sftp.Client
}

func dialSFTP(cfg connConfig) (remoteFS, error) {
	var authMethods []ssh.AuthMethod
	if cfg.PrivateKeyPath != "" {
		keyBytes, err := os.ReadFile(cfg.PrivateKeyPath)
		if err != nil {
			return nil, fmt.Errorf("read privateKeyPath %q: %w", cfg.PrivateKeyPath, err)
		}
		signer, err := ssh.ParsePrivateKey(keyBytes)
		if err != nil {
			return nil, fmt.Errorf("parse private key: %w", err)
		}
		authMethods = append(authMethods, ssh.PublicKeys(signer))
	}
	if cfg.Password != "" {
		authMethods = append(authMethods, ssh.Password(cfg.Password))
	}

	sshCfg := &ssh.ClientConfig{
		User:            cfg.Username,
		Auth:            authMethods,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         cfg.Timeout,
	}
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	sshConn, err := ssh.Dial("tcp", addr, sshCfg)
	if err != nil {
		return nil, fmt.Errorf("dial ssh %s: %w", addr, err)
	}
	sc, err := sftp.NewClient(sshConn)
	if err != nil {
		_ = sshConn.Close()
		return nil, fmt.Errorf("open sftp subsystem %s: %w", addr, err)
	}
	return &sftpRemoteFS{sshConn: sshConn, client: sc}, nil
}

func (s *sftpRemoteFS) List(dir string) ([]remoteEntry, error) {
	infos, err := s.client.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make([]remoteEntry, 0, len(infos))
	for _, info := range infos {
		out = append(out, remoteEntry{
			Name:  info.Name(),
			IsDir: info.IsDir(),
		})
	}
	return out, nil
}

func (s *sftpRemoteFS) Stat(remotePath string) (bool, bool, error) {
	info, err := s.client.Stat(remotePath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, false, nil
		}
		return false, false, err
	}
	return info.IsDir(), true, nil
}

func (s *sftpRemoteFS) MkdirAll(dir string) error {
	return s.client.MkdirAll(dir)
}

func (s *sftpRemoteFS) Remove(remotePath string) error {
	return s.client.Remove(remotePath)
}

func (s *sftpRemoteFS) Rename(oldPath, newPath string) error {
	return s.client.PosixRename(oldPath, newPath)
}

func (s *sftpRemoteFS) Open(remotePath string) (io.ReadCloser, error) {
	return s.client.Open(remotePath)
}

func (s *sftpRemoteFS) Upload(remotePath string, r io.Reader) error {
	f, err := s.client.Create(remotePath)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (s *sftpRemoteFS) Close() error {
	e1 := s.client.Close()
	e2 := s.sshConn.Close()
	if e1 != nil {
		return e1
	}
	return e2
}

func parsePort(raw json.RawMessage, protocol string) (int, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		if protocol == "sftp" {
			return 22, nil
		}
		return 21, nil
	}
	var p int
	if err := json.Unmarshal(trimmed, &p); err == nil && p > 0 {
		return p, nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		s = strings.TrimSpace(s)
		if s == "" {
			if protocol == "sftp" {
				return 22, nil
			}
			return 21, nil
		}
		v, err := strconv.Atoi(s)
		if err != nil || v <= 0 {
			return 0, fmt.Errorf("invalid port %q", s)
		}
		return v, nil
	}
	return 0, fmt.Errorf("invalid port value %s", string(trimmed))
}

func parseConnConfig(protocol, host string, rawPort json.RawMessage, user, pass, keyPath string, timeoutSec int) (connConfig, error) {
	proto := strings.ToLower(strings.TrimSpace(protocol))
	if proto == "" {
		proto = "ftp"
	}
	if proto != "ftp" && proto != "sftp" {
		return connConfig{}, fmt.Errorf("unsupported protocol %q (supported: ftp, sftp)", protocol)
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return connConfig{}, fmt.Errorf("host is required")
	}
	port, err := parsePort(rawPort, proto)
	if err != nil {
		return connConfig{}, err
	}
	timeout := time.Duration(timeoutSec) * time.Second
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return connConfig{
		Protocol:       proto,
		Host:           host,
		Port:           port,
		Username:       user,
		Password:       pass,
		PrivateKeyPath: keyPath,
		Timeout:        timeout,
	}, nil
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
	switch strings.ToLower(strings.TrimSpace(t)) {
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
		return columnar.ParseDataType(t)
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
