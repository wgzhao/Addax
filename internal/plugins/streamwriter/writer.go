package streamwriter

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
	"sync"
	"sync/atomic"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("streamwriter", func() spi.Writer {
		return &Writer{}
	})
}

// flexBool accepts JSON booleans as well as legacy stringified "true"/"false"
// values accepted by Java Addax (fastjson2).
type flexBool bool

func (b *flexBool) UnmarshalJSON(data []byte) error {
	var rawBool bool
	if err := json.Unmarshal(data, &rawBool); err == nil {
		*b = flexBool(rawBool)
		return nil
	}
	var rawStr string
	if err := json.Unmarshal(data, &rawStr); err == nil {
		switch strings.ToLower(strings.TrimSpace(rawStr)) {
		case "true":
			*b = true
			return nil
		case "false":
			*b = false
			return nil
		}
	}
	return fmt.Errorf("invalid boolean value %s", strings.TrimSpace(string(data)))
}

type rawParam struct {
	Print          *flexBool `json:"print"`
	FieldDelimiter string    `json:"fieldDelimiter"`
	NullFormat     string    `json:"nullFormat"`
	Path           string    `json:"path"`
	FileName       string    `json:"fileName"`
}

type Writer struct {
	jobID          string
	print          bool
	fieldDelimiter string
	nullFormat     string
	path           string
	fileName       string
	stagingDir     string

	stdoutMu      sync.Mutex
	discardedRows atomic.Int64
}

func (w *Writer) Init(raw json.RawMessage, jobID string) error {
	var p rawParam
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &p); err != nil {
			return fmt.Errorf("parse streamwriter parameter: %w", err)
		}
	}
	w.jobID = jobID
	w.print = true
	if p.Print != nil {
		w.print = bool(*p.Print)
	}
	w.fieldDelimiter = p.FieldDelimiter
	if w.fieldDelimiter == "" {
		w.fieldDelimiter = "\t"
	}
	w.nullFormat = p.NullFormat
	if w.nullFormat == "" {
		w.nullFormat = "null"
	}
	w.path = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	return nil
}

func (w *Writer) Prepare(_ context.Context, _ *columnar.Schema) error {
	if w.isFileMode() {
		if err := os.MkdirAll(w.path, 0o755); err != nil {
			return fmt.Errorf("create output dir %s: %w", w.path, err)
		}
		// Deterministic per-job staging directory enables idempotent split re-runs.
		w.stagingDir = filepath.Join(w.path, ".staging-"+w.jobID)
		if err := os.MkdirAll(w.stagingDir, 0o755); err != nil {
			return fmt.Errorf("create staging dir %s: %w", w.stagingDir, err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	if w.isFileMode() {
		partPath := filepath.Join(w.stagingDir, "part-"+splitID+".tmp")
		f, err := os.Create(partPath)
		if err != nil {
			return nil, fmt.Errorf("create split staging file %s: %w", partPath, err)
		}
		return &fileSplitWriter{
			parent:    w,
			partPath:  partPath,
			finalPath: filepath.Join(w.stagingDir, "part-"+splitID),
			file:      f,
			bw:        bufio.NewWriterSize(f, 256*1024),
			lineBuf:   make([]byte, 0, 1024),
		}, nil
	}
	if w.print {
		return &consoleSplitWriter{
			parent:  w,
			lineBuf: make([]byte, 0, 1024),
		}, nil
	}
	return &discardSplitWriter{parent: w}, nil
}

// CommitJob atomically assembles committed split files into the target file and
// cleans up staging so interrupted jobs never leave partial output.
func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	if !w.isFileMode() {
		return nil
	}
	targetPath := filepath.Join(w.path, w.fileName)
	tmpTarget := targetPath + ".commit.tmp"

	out, err := os.Create(tmpTarget)
	if err != nil {
		return fmt.Errorf("create commit file %s: %w", tmpTarget, err)
	}
	bw := bufio.NewWriterSize(out, 512*1024)
	for _, id := range splitIDs {
		partPath := filepath.Join(w.stagingDir, "part-"+id)
		in, err := os.Open(partPath)
		if err != nil {
			out.Close()
			_ = os.Remove(tmpTarget)
			return fmt.Errorf("open committed split %s: %w", partPath, err)
		}
		if _, err := io.Copy(bw, in); err != nil {
			in.Close()
			out.Close()
			_ = os.Remove(tmpTarget)
			return fmt.Errorf("merge split %s: %w", partPath, err)
		}
		in.Close()
	}
	if err := bw.Flush(); err != nil {
		out.Close()
		_ = os.Remove(tmpTarget)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(tmpTarget)
		return err
	}
	if err := os.Rename(tmpTarget, targetPath); err != nil {
		return fmt.Errorf("atomic rename to %s: %w", targetPath, err)
	}
	_ = os.RemoveAll(w.stagingDir)
	return nil
}

func (w *Writer) Close() error {
	return nil
}

func (w *Writer) isFileMode() bool {
	return w.path != "" && w.fileName != ""
}

// discardSplitWriter consumes batches without formatting (benchmark sink).
type discardSplitWriter struct {
	parent *Writer
}

func (d *discardSplitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	d.parent.discardedRows.Add(int64(batch.NumRows))
	return nil
}

func (d *discardSplitWriter) Commit(_ context.Context) error { return nil }
func (d *discardSplitWriter) Abort(_ context.Context) error  { return nil }

// consoleSplitWriter formats rows into a reusable buffer and writes to stdout.
type consoleSplitWriter struct {
	parent  *Writer
	lineBuf []byte
}

func (c *consoleSplitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	c.lineBuf = c.lineBuf[:0]
	for row := range batch.NumRows {
		c.lineBuf = appendFormattedRow(c.lineBuf, batch, row, c.parent.fieldDelimiter, c.parent.nullFormat)
	}
	c.parent.stdoutMu.Lock()
	_, err := os.Stdout.Write(c.lineBuf)
	c.parent.stdoutMu.Unlock()
	return err
}

func (c *consoleSplitWriter) Commit(_ context.Context) error { return nil }
func (c *consoleSplitWriter) Abort(_ context.Context) error  { return nil }

// fileSplitWriter writes a single split's output into its deterministic staging
// file and atomically renames it on Commit.
type fileSplitWriter struct {
	parent    *Writer
	partPath  string
	finalPath string
	file      *os.File
	bw        *bufio.Writer
	lineBuf   []byte
}

func (f *fileSplitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	for row := range batch.NumRows {
		f.lineBuf = f.lineBuf[:0]
		f.lineBuf = appendFormattedRow(f.lineBuf, batch, row, f.parent.fieldDelimiter, f.parent.nullFormat)
		if _, err := f.bw.Write(f.lineBuf); err != nil {
			return err
		}
	}
	return nil
}

func (f *fileSplitWriter) Commit(_ context.Context) error {
	if err := f.bw.Flush(); err != nil {
		_ = f.file.Close()
		return err
	}
	if err := f.file.Close(); err != nil {
		return err
	}
	return os.Rename(f.partPath, f.finalPath)
}

func (f *fileSplitWriter) Abort(_ context.Context) error {
	_ = f.file.Close()
	_ = os.Remove(f.partPath)
	return nil
}

func appendFormattedRow(dst []byte, batch *columnar.Batch, row int, delim, nullFmt string) []byte {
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
			dst = append(dst, col.BytesAt(row)...)
		case columnar.TypeBytes:
			raw := col.BytesAt(row)
			dst = append(dst, "0x"...)
			show := min(len(raw), 64)
			hexBuf := make([]byte, hex.EncodedLen(show))
			hex.Encode(hexBuf, raw[:show])
			for k := range hexBuf {
				if hexBuf[k] >= 'a' && hexBuf[k] <= 'f' {
					hexBuf[k] -= 'a' - 'A'
				}
			}
			dst = append(dst, hexBuf...)
			if len(raw) > show {
				dst = append(dst, fmt.Sprintf("...(%d bytes)", len(raw))...)
			}
		case columnar.TypeLong:
			dst = strconv.AppendInt(dst, col.Int64s[row], 10)
		case columnar.TypeDouble:
			startIdx := len(dst)
			dst = strconv.AppendFloat(dst, col.Float64s[row], 'f', -1, 64)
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
			t := time.UnixMicro(col.Int64s[row]).UTC()
			dst = t.AppendFormat(dst, "2006-01-02 15:04:05")
		}
	}
	dst = append(dst, '\n')
	return dst
}
