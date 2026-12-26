package txtfilewriter

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/wgzhao/addax/go-engine/internal/columnar"
	"github.com/wgzhao/addax/go-engine/internal/plugin"
)

func init() {
	plugin.RegisterWriter("txtfilewriter", func() plugin.Writer {
		return &Writer{}
	})
}

type rawParam struct {
	Path           string   `json:"path"`
	FileName       string   `json:"fileName"`
	WriteMode      string   `json:"writeMode"`
	FieldDelimiter string   `json:"fieldDelimiter"`
	FileFormat     string   `json:"fileFormat"`
	NullFormat     *string  `json:"nullFormat"`
	DateFormat     string   `json:"dateFormat"`
	Format         string   `json:"format"`
	Compress       string   `json:"compress"`
	Header         []string `json:"header"`
}

type Writer struct {
	jobID          string
	path           string
	fileName       string
	writeMode      string
	fieldDelimiter string
	fileFormat     string
	nullFormat     string
	dateLayout     string
	compress       string
	headerLine     string
	stagingDir     string
	devNullMode    bool
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	var p rawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse txtfilewriter parameter: %w", err)
	}
	w.jobID = jobID
	w.path = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.path == "" {
		return fmt.Errorf("txtfilewriter: path is required")
	}
	if w.path == "/dev/null" {
		w.devNullMode = true
	} else if w.fileName == "" {
		return fmt.Errorf("txtfilewriter: fileName is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("txtfilewriter: unsupported writeMode %q", p.WriteMode)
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
	} else {
		w.nullFormat = ""
	}

	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)

	w.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if w.compress != "" && w.compress != "gzip" && w.compress != "gz" {
		return fmt.Errorf("txtfilewriter: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}

	if len(p.Header) > 0 {
		w.headerLine = strings.Join(p.Header, w.fieldDelimiter) + "\n"
	}
	return nil
}

func (w *Writer) Prepare(_ context.Context, _ *columnar.Schema) error {
	if w.devNullMode {
		return nil
	}
	info, err := os.Stat(w.path)
	if err == nil && !info.IsDir() {
		return fmt.Errorf("txtfilewriter: path %q is a file, not a directory", w.path)
	}
	if os.IsNotExist(err) {
		if err := os.MkdirAll(w.path, 0o755); err != nil {
			return fmt.Errorf("txtfilewriter: create directory %q: %w", w.path, err)
		}
	} else if err != nil {
		return fmt.Errorf("txtfilewriter: stat path %q: %w", w.path, err)
	}

	entries, err := os.ReadDir(w.path)
	if err != nil {
		return fmt.Errorf("txtfilewriter: read dir %q: %w", w.path, err)
	}

	switch w.writeMode {
	case "truncate", "overwrite":
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), w.fileName) {
				if err := os.RemoveAll(filepath.Join(w.path, entry.Name())); err != nil {
					return fmt.Errorf("txtfilewriter: clean existing file %s: %w", entry.Name(), err)
				}
			}
		}
	case "nonconflict":
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), w.fileName) {
				return fmt.Errorf("txtfilewriter: file %q already exists under %q in nonConflict mode", entry.Name(), w.path)
			}
		}
	}

	w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
	if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("txtfilewriter: create staging dir: %w", err)
	}
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	base := fmt.Sprintf("%s__%s", w.fileName, splitID)
	if !strings.Contains(w.fileName, ".") {
		base = base + "." + w.fileFormat
	}
	if w.compress == "gzip" || w.compress == "gz" {
		base += ".gz"
	}
	return base
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (plugin.SplitWriter, error) {
	if w.devNullMode {
		f, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
		if err != nil {
			return nil, err
		}
		return w.newSplitWriter(f, "", "", true)
	}

	name := w.outputFileName(splitID)
	tmpPath := filepath.Join(w.stagingDir, name+".tmp")
	finalStagingPath := filepath.Join(w.stagingDir, name)
	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("txtfilewriter: create split file %s: %w", tmpPath, err)
	}
	return w.newSplitWriter(f, tmpPath, finalStagingPath, false)
}

func (w *Writer) newSplitWriter(f *os.File, tmpPath, finalPath string, devNull bool) (plugin.SplitWriter, error) {
	bw := bufio.NewWriterSize(f, 256*1024)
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
			_ = f.Close()
			return nil, err
		}
	}
	return &splitWriter{
		parent:    w,
		file:      f,
		bw:        bw,
		gz:        gz,
		out:       out,
		tmpPath:   tmpPath,
		finalPath: finalPath,
		devNull:   devNull,
		buf:       make([]byte, 0, 64*1024),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	if w.devNullMode {
		return nil
	}
	for _, id := range splitIDs {
		name := w.outputFileName(id)
		src := filepath.Join(w.stagingDir, name)
		dst := filepath.Join(w.path, name)
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("txtfilewriter: publish split file %s -> %s: %w", src, dst, err)
		}
	}
	_ = os.RemoveAll(w.stagingDir)
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent    *Writer
	file      *os.File
	bw        *bufio.Writer
	gz        *gzip.Writer
	out       io.Writer
	tmpPath   string
	finalPath string
	devNull   bool
	buf       []byte
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	delim := s.parent.fieldDelimiter
	nullFmt := s.parent.nullFormat
	dateLayout := s.parent.dateLayout
	isCSV := s.parent.fileFormat == "csv"

	// Format an entire batch into a reusable scratch buffer before writing
	// to amortize io.Writer call overhead.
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
	if s.gz != nil {
		if err := s.gz.Close(); err != nil {
			_ = s.file.Close()
			return err
		}
	}
	if err := s.bw.Flush(); err != nil {
		_ = s.file.Close()
		return err
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	if s.devNull {
		return nil
	}
	return os.Rename(s.tmpPath, s.finalPath)
}

func (s *splitWriter) Abort(_ context.Context) error {
	if s.gz != nil {
		_ = s.gz.Close()
	}
	_ = s.file.Close()
	if !s.devNull && s.tmpPath != "" {
		_ = os.Remove(s.tmpPath)
	}
	return nil
}

func appendRow(
	dst []byte,
	batch *columnar.Batch,
	row int,
	delim string,
	nullFmt string,
	dateLayout string,
	isCSV bool,
) []byte {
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
			raw := col.BytesAt(row)
			dst = append(dst, raw...)
		case columnar.TypeLong:
			dst = strconv.AppendInt(dst, col.Int64s[row], 10)
		case columnar.TypeDouble:
			dst = strconv.AppendFloat(dst, col.Float64s[row], 'f', -1, 64)
		case columnar.TypeBool:
			dst = strconv.AppendBool(dst, col.Bools[row])
		case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			t := time.UnixMicro(col.Int64s[row]).UTC()
			dst = t.AppendFormat(dst, dateLayout)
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
