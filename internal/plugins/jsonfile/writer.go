package jsonfile

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("jsonfilewriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	Path       string           `json:"path"`
	FileName   string           `json:"fileName"`
	WriteMode  string           `json:"writeMode"`
	SingleLine *config.FlexBool `json:"singleLine"`
	FileFormat string           `json:"fileFormat"`
	Compress   string           `json:"compress"`
	DateFormat string           `json:"dateFormat"`
	Format     string           `json:"format"`
	Header     []string         `json:"header"`
	Column     []string         `json:"column"`
}

type Writer struct {
	jobID       string
	path        string
	fileName    string
	writeMode   string
	singleLine  bool
	compress    string
	dateLayout  string
	colNames    []string
	schema      *columnar.Schema
	stagingDir  string
	devNullMode bool
	namer       *fileformat.SplitFileNamer
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse jsonfilewriter parameter: %w", err)
	}
	w.jobID = jobID
	w.path = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.path == "" {
		return fmt.Errorf("jsonfilewriter: path is required")
	}
	if w.path == "/dev/null" {
		w.devNullMode = true
	} else if w.fileName == "" {
		return fmt.Errorf("jsonfilewriter: fileName is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("jsonfilewriter: unsupported writeMode %q", p.WriteMode)
	}

	if p.SingleLine != nil {
		w.singleLine = p.SingleLine.Bool()
	} else {
		ff := strings.ToLower(strings.TrimSpace(p.FileFormat))
		w.singleLine = ff != "array" && ff != "jsonarray"
	}

	w.compress = strings.ToLower(strings.TrimSpace(p.Compress))
	if w.compress != "" && w.compress != "gzip" && w.compress != "gz" {
		return fmt.Errorf("jsonfilewriter: unsupported compress %q (supported: gzip/gz)", p.Compress)
	}

	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)

	if len(p.Header) > 0 {
		w.colNames = p.Header
	} else if len(p.Column) > 0 {
		w.colNames = p.Column
	}
	return nil
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	w.schema = schema
	w.namer = fileformat.NewSplitFileNamer()
	if w.devNullMode {
		return nil
	}
	info, err := os.Stat(w.path)
	if err == nil && !info.IsDir() {
		return fmt.Errorf("jsonfilewriter: path %q is a file, not a directory", w.path)
	}
	if os.IsNotExist(err) {
		if err := os.MkdirAll(w.path, 0o755); err != nil {
			return fmt.Errorf("jsonfilewriter: create directory %q: %w", w.path, err)
		}
	} else if err != nil {
		return fmt.Errorf("jsonfilewriter: stat path %q: %w", w.path, err)
	}

	entries, err := os.ReadDir(w.path)
	if err != nil {
		return fmt.Errorf("jsonfilewriter: read dir %q: %w", w.path, err)
	}
	switch w.writeMode {
	case "truncate", "overwrite":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				if err := os.RemoveAll(filepath.Join(w.path, entry.Name())); err != nil {
					return fmt.Errorf("jsonfilewriter: clean existing file %s: %w", entry.Name(), err)
				}
			}
		}
	case "nonconflict":
		for _, entry := range entries {
			if fileformat.MatchesOutputPrefix(entry.Name(), w.fileName) {
				return fmt.Errorf("jsonfilewriter: file %q already exists under %q in nonConflict mode", entry.Name(), w.path)
			}
		}
	}

	w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
	if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("jsonfilewriter: create staging dir: %w", err)
	}
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	defaultExt := ".json"
	if w.singleLine {
		defaultExt = ".jsonl"
	}
	var compressExt string
	if w.compress == "gzip" || w.compress == "gz" {
		compressExt = ".gz"
	}
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, defaultExt, compressExt)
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
	finalPath := filepath.Join(w.stagingDir, name)
	f, err := os.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("jsonfilewriter: create split file %s: %w", tmpPath, err)
	}
	return w.newSplitWriter(f, tmpPath, finalPath, false)
}

func (w *Writer) newSplitWriter(f *os.File, tmpPath, finalPath string, devNull bool) (spi.SplitWriter, error) {
	bw := bufio.NewWriterSize(f, 256*1024)
	var (
		out io.Writer = bw
		gz  *gzip.Writer
	)
	if w.compress == "gzip" || w.compress == "gz" {
		gz = gzip.NewWriter(bw)
		out = gz
	}
	if !w.singleLine {
		if _, err := io.WriteString(out, "[\n"); err != nil {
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
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("jsonfilewriter: publish split file %s -> %s: %w", src, dst, err)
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
	wroteRows bool
}

func (s *splitWriter) fieldName(batch *columnar.Batch, colIdx int) string {
	if colIdx < len(s.parent.colNames) && s.parent.colNames[colIdx] != "" {
		return s.parent.colNames[colIdx]
	}
	if batch.Schema != nil && colIdx < len(batch.Schema.Fields) && batch.Schema.Fields[colIdx].Name != "" {
		return batch.Schema.Fields[colIdx].Name
	}
	if s.parent.schema != nil && colIdx < len(s.parent.schema.Fields) && s.parent.schema.Fields[colIdx].Name != "" {
		return s.parent.schema.Fields[colIdx].Name
	}
	return fmt.Sprintf("col_%d", colIdx)
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	dateLayout := s.parent.dateLayout
	obj := make(map[string]any, len(batch.Columns))

	for row := range batch.NumRows {
		clear(obj)
		for i := range batch.Columns {
			name := s.fieldName(batch, i)
			col := &batch.Columns[i]
			if col.IsNull(row) {
				obj[name] = nil
				continue
			}
			switch col.Type {
			case columnar.TypeString:
				obj[name] = string(col.BytesAt(row))
			case columnar.TypeBytes:
				obj[name] = base64.StdEncoding.EncodeToString(col.BytesAt(row))
			case columnar.TypeLong:
				obj[name] = col.Int64s[row]
			case columnar.TypeDouble:
				obj[name] = col.Float64s[row]
			case columnar.TypeBool:
				obj[name] = col.Bools[row]
			case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				obj[name] = time.UnixMicro(col.Int64s[row]).UTC().Format(dateLayout)
			}
		}

		encoded, err := json.Marshal(obj)
		if err != nil {
			return err
		}
		if !s.parent.singleLine {
			if s.wroteRows {
				if _, err := io.WriteString(s.out, ",\n"); err != nil {
					return err
				}
			}
			if _, err := s.out.Write(encoded); err != nil {
				return err
			}
			s.wroteRows = true
		} else {
			encoded = append(encoded, '\n')
			if _, err := s.out.Write(encoded); err != nil {
				return err
			}
			s.wroteRows = true
		}
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error {
	if !s.parent.singleLine {
		tail := "]\n"
		if s.wroteRows {
			tail = "\n]\n"
		}
		if _, err := io.WriteString(s.out, tail); err != nil {
			_ = s.file.Close()
			return err
		}
	}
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
	if !s.wroteRows {
		_ = os.Remove(s.tmpPath)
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
