package excel

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/xuri/excelize/v2"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("excelwriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	Path       string   `json:"path"`
	FileName   string   `json:"fileName"`
	Sheet      string   `json:"sheet"`
	WriteMode  string   `json:"writeMode"`
	Header     []string `json:"header"`
	DateFormat string   `json:"dateFormat"`
	Format     string   `json:"format"`
}

type Writer struct {
	jobID      string
	path       string
	fileName   string
	sheet      string
	writeMode  string
	header     []string
	dateLayout string
	stagingDir string
	namer      *fileformat.SplitFileNamer
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse excelwriter parameter: %w", err)
	}
	w.jobID = jobID
	w.path = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.path == "" {
		return fmt.Errorf("excelwriter: path is required")
	}
	if w.fileName == "" {
		return fmt.Errorf("excelwriter: fileName is required")
	}
	w.sheet = strings.TrimSpace(p.Sheet)
	if w.sheet == "" {
		w.sheet = "Sheet1"
	}
	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("excelwriter: unsupported writeMode %q", p.WriteMode)
	}
	w.header = p.Header
	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)
	return nil
}

func (w *Writer) Prepare(_ context.Context, _ *columnar.Schema) error {
	w.namer = fileformat.NewSplitFileNamer()
	info, err := os.Stat(w.path)
	if err == nil && !info.IsDir() {
		return fmt.Errorf("excelwriter: path %q is a file, not a directory", w.path)
	}
	if os.IsNotExist(err) {
		if err := os.MkdirAll(w.path, 0o755); err != nil {
			return fmt.Errorf("excelwriter: create directory %q: %w", w.path, err)
		}
	} else if err != nil {
		return fmt.Errorf("excelwriter: stat path %q: %w", w.path, err)
	}

	basePrefix := strings.TrimSuffix(w.fileName, ".xlsx")
	entries, err := os.ReadDir(w.path)
	if err != nil {
		return fmt.Errorf("excelwriter: read dir %q: %w", w.path, err)
	}
	switch w.writeMode {
	case "truncate", "overwrite":
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), basePrefix) {
				if err := os.RemoveAll(filepath.Join(w.path, entry.Name())); err != nil {
					return fmt.Errorf("excelwriter: clean existing file %s: %w", entry.Name(), err)
				}
			}
		}
	case "nonconflict":
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), basePrefix) {
				return fmt.Errorf("excelwriter: file %q already exists under %q in nonConflict mode", entry.Name(), w.path)
			}
		}
	}

	w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
	if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("excelwriter: create staging dir: %w", err)
	}
	return nil
}

func (w *Writer) outputFileName(splitID string) string {
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, ".xlsx", "")
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	f := excelize.NewFile()
	defaultSheet := f.GetSheetName(0)
	if w.sheet != defaultSheet {
		if err := f.SetSheetName(defaultSheet, w.sheet); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("excelwriter: rename sheet to %q: %w", w.sheet, err)
		}
	}
	sw, err := f.NewStreamWriter(w.sheet)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("excelwriter: create stream writer: %w", err)
	}

	rowIdx := 1
	if len(w.header) > 0 {
		hdrRow := make([]any, len(w.header))
		for i, h := range w.header {
			hdrRow[i] = h
		}
		cell, err := excelize.CoordinatesToCellName(1, rowIdx)
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := sw.SetRow(cell, hdrRow); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("excelwriter: write header row: %w", err)
		}
		rowIdx++
	}

	name := w.outputFileName(splitID)
	return &splitWriter{
		parent:    w,
		file:      f,
		stream:    sw,
		tmpPath:   filepath.Join(w.stagingDir, name+".tmp"),
		finalPath: filepath.Join(w.stagingDir, name),
		rowIdx:    rowIdx,
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	single := len(splitIDs) == 1
	for _, id := range splitIDs {
		name := w.outputFileName(id)
		dstName := name
		if single {
			dstName = strings.TrimSuffix(w.fileName, ".xlsx") + ".xlsx"
		}
		src := filepath.Join(w.stagingDir, name)
		dst := filepath.Join(w.path, dstName)
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("excelwriter: publish split file %s -> %s: %w", src, dst, err)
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
	file      *excelize.File
	stream    *excelize.StreamWriter
	tmpPath   string
	finalPath string
	rowIdx    int
	rowBuf    []any
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	numCols := len(batch.Columns)
	if cap(s.rowBuf) < numCols {
		s.rowBuf = make([]any, numCols)
	} else {
		s.rowBuf = s.rowBuf[:numCols]
	}

	dateLayout := s.parent.dateLayout
	for row := range batch.NumRows {
		for i := range batch.Columns {
			col := &batch.Columns[i]
			if col.IsNull(row) {
				s.rowBuf[i] = nil
				continue
			}
			switch col.Type {
			case columnar.TypeString, columnar.TypeBytes:
				s.rowBuf[i] = string(col.BytesAt(row))
			case columnar.TypeLong:
				s.rowBuf[i] = col.Int64s[row]
			case columnar.TypeDouble:
				s.rowBuf[i] = col.Float64s[row]
			case columnar.TypeBool:
				s.rowBuf[i] = col.Bools[row]
			case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
				s.rowBuf[i] = time.UnixMicro(col.Int64s[row]).UTC().Format(dateLayout)
			}
		}
		cell, err := excelize.CoordinatesToCellName(1, s.rowIdx)
		if err != nil {
			return err
		}
		if err := s.stream.SetRow(cell, s.rowBuf); err != nil {
			return fmt.Errorf("excelwriter: set row %d: %w", s.rowIdx, err)
		}
		s.rowIdx++
	}
	return nil
}

func (s *splitWriter) Commit(_ context.Context) error {
	if err := s.stream.Flush(); err != nil {
		_ = s.file.Close()
		return fmt.Errorf("excelwriter: flush stream: %w", err)
	}
	outFile, err := os.Create(s.tmpPath)
	if err != nil {
		_ = s.file.Close()
		return fmt.Errorf("excelwriter: create %s: %w", s.tmpPath, err)
	}
	if err := s.file.Write(outFile); err != nil {
		_ = outFile.Close()
		_ = os.Remove(s.tmpPath)
		_ = s.file.Close()
		return fmt.Errorf("excelwriter: write %s: %w", s.tmpPath, err)
	}
	if err := outFile.Close(); err != nil {
		_ = s.file.Close()
		return err
	}
	if err := s.file.Close(); err != nil {
		return err
	}
	return os.Rename(s.tmpPath, s.finalPath)
}

func (s *splitWriter) Abort(_ context.Context) error {
	_ = s.file.Close()
	if s.tmpPath != "" {
		_ = os.Remove(s.tmpPath)
	}
	return nil
}
