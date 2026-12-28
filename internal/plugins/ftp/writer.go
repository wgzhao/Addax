package ftpplugin

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("ftpwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	Protocol       string          `json:"protocol"`
	Host           string          `json:"host"`
	Port           json.RawMessage `json:"port"`
	Username       string          `json:"username"`
	Password       string          `json:"password"`
	PrivateKeyPath string          `json:"privateKeyPath"`
	Timeout        int             `json:"timeout"`
	Path           string          `json:"path"`
	FileName       string          `json:"fileName"`
	WriteMode      string          `json:"writeMode"`
	FieldDelimiter string          `json:"fieldDelimiter"`
	FileFormat     string          `json:"fileFormat"`
	NullFormat     *string         `json:"nullFormat"`
	DateFormat     string          `json:"dateFormat"`
	Format         string          `json:"format"`
	Compress       string          `json:"compress"`
	Header         []string        `json:"header"`
}

type Writer struct {
	connCfg        connConfig
	dial           func(connConfig) (remoteFS, error)
	remoteDir      string
	fileName       string
	writeMode      string
	fieldDelimiter string
	fileFormat     string
	nullFormat     string
	dateLayout     string
	compress       string
	headerLine     string
	namer          *fileformat.SplitFileNamer
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse ftpwriter parameter: %w", err)
	}
	cfg, err := parseConnConfig(p.Protocol, p.Host, p.Port, p.Username, p.Password, p.PrivateKeyPath, p.Timeout)
	if err != nil {
		return fmt.Errorf("ftpwriter: %w", err)
	}
	w.connCfg = cfg
	if w.dial == nil {
		w.dial = dialRemoteFS
	}

	w.remoteDir = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.remoteDir == "" {
		return fmt.Errorf("ftpwriter: path is required")
	}
	if w.fileName == "" {
		return fmt.Errorf("ftpwriter: fileName is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("ftpwriter: unsupported writeMode %q", p.WriteMode)
	}

	w.fieldDelimiter = p.FieldDelimiter
	if w.fieldDelimiter == "" {
		w.fieldDelimiter = ","
	}
	w.fileFormat = strings.ToLower(strings.TrimSpace(p.FileFormat))
	if w.fileFormat == "" {
		w.fileFormat = "txt"
	}
	if p.NullFormat != nil {
		w.nullFormat = *p.NullFormat
	}
	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)

	w.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if w.compress != "" && w.compress != "gzip" && w.compress != "gz" {
		return fmt.Errorf("ftpwriter: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}
	if len(p.Header) > 0 {
		w.headerLine = strings.Join(p.Header, w.fieldDelimiter) + "\n"
	}
	w.namer = fileformat.NewSplitFileNamer()
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	var compressExt string
	if w.compress == "gzip" || w.compress == "gz" {
		compressExt = ".gz"
	}
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, "."+w.fileFormat, compressExt)
}

func (w *Writer) Prepare(_ context.Context, _ *columnar.Schema) error {
	fs, err := w.dial(w.connCfg)
	if err != nil {
		return fmt.Errorf("ftpwriter: connect: %w", err)
	}
	defer fs.Close()

	if err := fs.MkdirAll(w.remoteDir); err != nil {
		return fmt.Errorf("ftpwriter: mkdir %s: %w", w.remoteDir, err)
	}

	if w.writeMode == "append" {
		return nil
	}
	entries, err := fs.List(w.remoteDir)
	if err != nil {
		return fmt.Errorf("ftpwriter: list %s: %w", w.remoteDir, err)
	}
	for _, e := range entries {
		if e.IsDir || !fileformat.MatchesOutputPrefix(e.Name, w.fileName) {
			continue
		}
		if w.writeMode == "nonconflict" {
			return fmt.Errorf("ftpwriter: file %q already exists under %s in nonConflict mode", e.Name, w.remoteDir)
		}
		if err := fs.Remove(path.Join(w.remoteDir, e.Name)); err != nil {
			return fmt.Errorf("ftpwriter: remove existing %s: %w", e.Name, err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	tmpFile, err := os.CreateTemp("", "addax-ftp-split-*")
	if err != nil {
		return nil, fmt.Errorf("ftpwriter: create temp spool file: %w", err)
	}
	bw := bufio.NewWriterSize(tmpFile, 256*1024)
	var (
		out io.Writer = bw
		gz  *gzip.Writer
	)
	if w.compress == "gzip" || w.compress == "gz" {
		gz = gzip.NewWriter(bw)
		out = gz
	}
	if w.headerLine != "" {
		if _, err := io.WriteString(out, w.headerLine); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpFile.Name())
			return nil, err
		}
	}
	return &splitWriter{
		parent:     w,
		remoteName: w.outputFileName(splitID),
		tmpFile:    tmpFile,
		bw:         bw,
		gz:         gz,
		out:        out,
		buf:        make([]byte, 0, 64*1024),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent     *Writer
	remoteName string
	tmpFile    *os.File
	bw         *bufio.Writer
	gz         *gzip.Writer
	out        io.Writer
	buf        []byte
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	delim := s.parent.fieldDelimiter
	nullFmt := s.parent.nullFormat
	dateLayout := s.parent.dateLayout
	isCSV := s.parent.fileFormat == "csv"

	s.buf = s.buf[:0]
	for row := range batch.NumRows {
		s.buf = appendRow(s.buf, batch, row, delim, nullFmt, dateLayout, isCSV)
		if len(s.buf) >= 60*1024 {
			if _, err := s.out.Write(s.buf); err != nil {
				return err
			}
			s.buf = s.buf[:0]
		}
	}
	if len(s.buf) > 0 {
		if _, err := s.out.Write(s.buf); err != nil {
			return err
		}
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error {
	tmpName := s.tmpFile.Name()
	defer os.Remove(tmpName)

	if s.gz != nil {
		if err := s.gz.Close(); err != nil {
			_ = s.tmpFile.Close()
			return err
		}
	}
	if err := s.bw.Flush(); err != nil {
		_ = s.tmpFile.Close()
		return err
	}
	if _, err := s.tmpFile.Seek(0, io.SeekStart); err != nil {
		_ = s.tmpFile.Close()
		return err
	}
	defer s.tmpFile.Close()

	fs, err := s.parent.dial(s.parent.connCfg)
	if err != nil {
		return fmt.Errorf("ftpwriter: connect for upload: %w", err)
	}
	defer fs.Close()

	finalPath := path.Join(s.parent.remoteDir, s.remoteName)
	tmpRemote := path.Join(s.parent.remoteDir, "."+s.remoteName+".tmp")
	if err := fs.Upload(tmpRemote, s.tmpFile); err != nil {
		return fmt.Errorf("ftpwriter: upload %s: %w", tmpRemote, err)
	}
	if err := fs.Rename(tmpRemote, finalPath); err != nil {
		_ = fs.Remove(tmpRemote)
		return fmt.Errorf("ftpwriter: commit rename %s -> %s: %w", tmpRemote, finalPath, err)
	}
	return nil
}

func (s *splitWriter) Abort(_ context.Context) error {
	if s.gz != nil {
		_ = s.gz.Close()
	}
	tmpName := s.tmpFile.Name()
	_ = s.tmpFile.Close()
	_ = os.Remove(tmpName)
	return nil
}

func appendRow(dst []byte, batch *columnar.Batch, row int, delim, nullFmt, dateLayout string, isCSV bool) []byte {
	for i := range batch.Columns {
		if i > 0 {
			dst = append(dst, delim...)
		}
		col := &batch.Columns[i]
		if col.IsNull(row) {
			dst = append(dst, nullFmt...)
			continue
		}
		switch col.Type {
		case columnar.TypeString:
			raw := col.BytesAt(row)
			if isCSV && needsCSVQuote(raw, delim) {
				dst = appendCSVQuoted(dst, raw)
			} else {
				dst = append(dst, raw...)
			}
		case columnar.TypeBytes:
			dst = append(dst, col.BytesAt(row)...)
		case columnar.TypeLong:
			dst = strconv.AppendInt(dst, col.Int64s[row], 10)
		case columnar.TypeDouble:
			startIdx := len(dst)
			dst = strconv.AppendFloat(dst, col.Float64s[row], 'f', -1, 64)
			// Match Java Double.toString for integral floats (e.g. 0.0 instead of 0).
			hasDot := false
			for _, b := range dst[startIdx:] {
				if b == '.' || b == 'e' || b == 'E' {
					hasDot = true
					break
				}
			}
			if !hasDot {
				dst = append(dst, '.', '0')
			}
		case columnar.TypeBool:
			dst = strconv.AppendBool(dst, col.Bools[row])
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			dst = time.UnixMicro(col.Int64s[row]).UTC().AppendFormat(dst, dateLayout)
		default:
			raw := col.BytesAt(row)
			var tmp [64]byte
			n := hex.Encode(tmp[:], raw[:min(len(raw), 32)])
			dst = append(dst, tmp[:n]...)
		}
	}
	return append(dst, '\n')
}

func needsCSVQuote(b []byte, delim string) bool {
	delimByte := byte(',')
	if len(delim) > 0 {
		delimByte = delim[0]
	}
	for _, c := range b {
		if c == delimByte || c == '"' || c == '\n' || c == '\r' {
			return true
		}
	}
	return false
}

func appendCSVQuoted(dst, b []byte) []byte {
	dst = append(dst, '"')
	for _, c := range b {
		if c == '"' {
			dst = append(dst, '"', '"')
		} else {
			dst = append(dst, c)
		}
	}
	return append(dst, '"')
}
