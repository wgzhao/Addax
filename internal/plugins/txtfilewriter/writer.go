package txtfilewriter

import (
	"bufio"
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

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("txtfilewriter", func() spi.Writer {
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
	Table          string   `json:"table"`
	Column         []string `json:"column"`
	BatchSize      int      `json:"batchSize"`
}

type Writer struct {
	jobID              string
	path               string
	fileName           string
	writeMode          string
	fieldDelimiter     string
	fileFormat         string
	nullFormat         string
	dateLayout         string
	dateOnlyLayout     string
	hasExplicitDateFmt bool
	compress           string
	headerLine         string
	sqlTable           string
	sqlColumns         []string
	sqlBatchSize       int
	stagingDir         string
	devNullMode        bool
	namer              *fileformat.SplitFileNamer
	logger             spi.Logger
}

func (w *Writer) SetLogger(l spi.Logger) {
	if l != nil {
		w.logger = l
	}
}

func (w *Writer) log() spi.Logger {
	if w.logger != nil {
		return w.logger
	}
	return spi.NopLogger{}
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

	df := strings.TrimSpace(p.DateFormat)
	if df == "" {
		df = strings.TrimSpace(p.Format)
	}
	w.hasExplicitDateFmt = df != ""
	w.dateLayout = javaDateFormatToGo(df)
	if w.hasExplicitDateFmt {
		w.dateOnlyLayout = w.dateLayout
	} else {
		w.dateOnlyLayout = "2006-01-02"
	}

	w.sqlTable = strings.TrimSpace(p.Table)
	w.sqlColumns = p.Column
	w.sqlBatchSize = p.BatchSize
	if w.sqlBatchSize <= 0 {
		w.sqlBatchSize = 1000
	}

	normComp, err := fileformat.NormalizeCompress(p.Compress)
	if err != nil {
		return fmt.Errorf("txtfilewriter: %w", err)
	}
	w.compress = normComp

	if len(p.Header) > 0 {
		w.headerLine = strings.Join(p.Header, w.fieldDelimiter) + "\n"
	}
	return nil
}

func (w *Writer) Prepare(_ context.Context, _ *columnar.Schema) error {
	w.namer = fileformat.NewSplitFileNamer()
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

	cleaned := 0
	switch w.writeMode {
	case "truncate", "overwrite":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				if err := os.RemoveAll(filepath.Join(w.path, entry.Name())); err != nil {
					return fmt.Errorf("txtfilewriter: clean existing file %s: %w", entry.Name(), err)
				}
				w.log().Debug("txtfile", "deleted existing file %s", entry.Name())
				cleaned++
			}
		}
	case "nonconflict":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				return fmt.Errorf("txtfilewriter: file %q already exists under %q in nonConflict mode", entry.Name(), w.path)
			}
		}
	}
	w.log().Info("txtfile", "prepared dir=%s format=%s compress=%s writeMode=%s cleaned=%d",
		w.path, w.fileFormat, w.compress, w.writeMode, cleaned)

	w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
	if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("txtfilewriter: create staging dir: %w", err)
	}
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, "."+w.fileFormat, fileformat.CompressExt(w.compress))
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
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

func (w *Writer) newSplitWriter(f *os.File, tmpPath, finalPath string, devNull bool) (spi.SplitWriter, error) {
	bw := bufio.NewWriterSize(f, 256*1024)
	var (
		out  io.Writer = bw
		comp io.WriteCloser
	)
	if w.compress != "" {
		cw, err := fileformat.WrapWriter(bw, w.compress)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		comp = cw
		out = cw
	}
	if w.headerLine != "" {
		if _, err := io.WriteString(out, w.headerLine); err != nil {
			if comp != nil {
				_ = comp.Close()
			}
			_ = f.Close()
			return nil, err
		}
	}
	return &splitWriter{
		parent:    w,
		file:      f,
		bw:        bw,
		comp:      comp,
		out:       out,
		tmpPath:   tmpPath,
		finalPath: finalPath,
		devNull:   devNull,
		buf:       make([]byte, 0, 64*1024),
	}, nil
}

func (w *Writer) singleOutputFileName() string {
	base := w.fileName
	if !strings.Contains(w.fileName, ".") {
		base = base + "." + w.fileFormat
	}
	base += fileformat.CompressExt(w.compress)
	return base
}

func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	if w.devNullMode {
		return nil
	}
	single := len(splitIDs) == 1
	published := 0
	skipped := 0
	for _, id := range splitIDs {
		name := w.outputFileName(id)
		dstName := name
		if single {
			dstName = w.singleOutputFileName()
		}
		src := filepath.Join(w.stagingDir, name)
		if _, err := os.Stat(src); os.IsNotExist(err) {
			skipped++
			continue
		}
		dst := filepath.Join(w.path, dstName)
		if w.writeMode == "append" {
			if _, err := os.Stat(dst); err == nil {
				if err := appendFileContents(dst, src); err != nil {
					return fmt.Errorf("txtfilewriter: append split file %s -> %s: %w", src, dst, err)
				}
				_ = os.Remove(src)
				w.log().Debug("txtfile", "appended %s", dst)
				published++
				continue
			}
		}
		if err := os.Rename(src, dst); err != nil {
			if os.IsNotExist(err) {
				skipped++
				continue
			}
			return fmt.Errorf("txtfilewriter: publish split file %s -> %s: %w", src, dst, err)
		}
		w.log().Debug("txtfile", "published %s", dst)
		published++
	}
	_ = os.RemoveAll(w.stagingDir)
	w.log().Info("txtfile", "published %d file(s) to %s (skipped %d empty split(s))", published, w.path, skipped)
	return nil
}

func appendFileContents(dstPath, srcPath string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent      *Writer
	file        *os.File
	bw          *bufio.Writer
	comp        io.WriteCloser
	out         io.Writer
	tmpPath     string
	finalPath   string
	devNull     bool
	buf         []byte
	rowsWritten int64
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	s.rowsWritten += int64(batch.NumRows)
	if s.parent.fileFormat == "sql" {
		return s.writeSQLBatch(batch)
	}
	delim := s.parent.fieldDelimiter
	nullFmt := s.parent.nullFormat
	dateLayout := s.parent.dateLayout
	dateOnlyLayout := s.parent.dateOnlyLayout
	isCSV := s.parent.fileFormat == "csv" || (s.parent.fileFormat == "text" && delim == ",")

	// Format an entire batch into a reusable scratch buffer before writing
	// to amortize io.Writer call overhead.
	s.buf = s.buf[:0]
	for row := range batch.NumRows {
		s.buf = appendRow(s.buf, batch, row, delim, nullFmt, dateLayout, dateOnlyLayout, isCSV)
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

func (s *splitWriter) writeSQLBatch(batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	table := s.parent.sqlTable
	if table == "" {
		table = strings.TrimSuffix(s.parent.fileName, filepath.Ext(s.parent.fileName))
	}
	cols := s.parent.sqlColumns
	if len(cols) == 0 && batch.Schema != nil {
		cols = make([]string, len(batch.Schema.Fields))
		for i, f := range batch.Schema.Fields {
			cols[i] = f.Name
		}
	}
	prefix := fmt.Sprintf("INSERT INTO %s(%s) VALUES ", table, strings.Join(cols, ","))
	chunk := s.parent.sqlBatchSize
	if chunk <= 0 {
		chunk = 1000
	}
	s.buf = s.buf[:0]
	for start := 0; start < batch.NumRows; start += chunk {
		end := min(start+chunk, batch.NumRows)
		s.buf = append(s.buf, prefix...)
		for row := start; row < end; row++ {
			if row > start {
				s.buf = append(s.buf, ", "...)
			}
			s.buf = append(s.buf, '(')
			for i := range batch.Columns {
				if i > 0 {
					s.buf = append(s.buf, ',')
				}
				col := &batch.Columns[i]
				if col.IsNull(row) {
					s.buf = append(s.buf, "NULL"...)
					continue
				}
				switch col.Type {
				case columnar.TypeLong:
					s.buf = strconv.AppendInt(s.buf, col.Int64s[row], 10)
				case columnar.TypeDouble:
					s.buf = strconv.AppendFloat(s.buf, col.Float64s[row], 'f', -1, 64)
				case columnar.TypeBool:
					if col.Bools[row] {
						s.buf = append(s.buf, '1')
					} else {
						s.buf = append(s.buf, '0')
					}
				case columnar.TypeDate:
					t := time.UnixMicro(col.Int64s[row]).UTC()
					s.buf = append(s.buf, '\'')
					s.buf = t.AppendFormat(s.buf, s.parent.dateOnlyLayout)
					s.buf = append(s.buf, '\'')
				case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
					t := time.UnixMicro(col.Int64s[row]).UTC()
					s.buf = append(s.buf, '\'')
					s.buf = t.AppendFormat(s.buf, s.parent.dateLayout)
					s.buf = append(s.buf, '\'')
				default:
					raw := col.BytesAt(row)
					s.buf = append(s.buf, '\'')
					for _, b := range raw {
						if b == '\'' {
							s.buf = append(s.buf, '\'', '\'')
						} else {
							s.buf = append(s.buf, b)
						}
					}
					s.buf = append(s.buf, '\'')
				}
			}
			s.buf = append(s.buf, ')')
		}
		s.buf = append(s.buf, ';', '\n')
	}
	_, err := s.out.Write(s.buf)
	return err
}

func (s *splitWriter) Commit(_ context.Context) error {
	if s.comp != nil {
		if err := s.comp.Close(); err != nil {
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
	if s.rowsWritten == 0 {
		_ = os.Remove(s.tmpPath)
		return nil
	}
	return os.Rename(s.tmpPath, s.finalPath)
}

func (s *splitWriter) Abort(_ context.Context) error {
	if s.comp != nil {
		_ = s.comp.Close()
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
	dateOnlyLayout string,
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
		case columnar.TypeDate:
			t := time.UnixMicro(col.Int64s[row]).UTC()
			dst = t.AppendFormat(dst, dateOnlyLayout)
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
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
	if len(b) > 0 && (b[0] == ' ' || b[len(b)-1] == ' ' || b[0] == '\t' || b[len(b)-1] == '\t') {
		return true
	}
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
