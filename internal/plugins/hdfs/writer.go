package hdfsplugin

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("hdfswriter", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	DefaultFS                string                  `json:"defaultFS"`
	HdfsSitePath             string                  `json:"hdfsSitePath"`
	HadoopConfig             map[string]string       `json:"hadoopConfig"`
	Username                 string                  `json:"username"`
	HadoopUser               string                  `json:"hadoopUser"`
	HaveKerberos             config.FlexBool         `json:"haveKerberos"`
	KerberosKeytabFilePath   string                  `json:"kerberosKeytabFilePath"`
	KerberosPrincipal        string                  `json:"kerberosPrincipal"`
	KerberosKrb5ConfPath     string                  `json:"kerberosKrb5ConfPath"`
	KerberosServicePrincipal string                  `json:"kerberosServicePrincipal"`
	KerberosCCachePath       string                  `json:"kerberosCCachePath"`
	Path                     string                  `json:"path"`
	FileName                 string                  `json:"fileName"`
	FileType                 string                  `json:"fileType"`
	WriteMode                string                  `json:"writeMode"`
	FieldDelimiter           string                  `json:"fieldDelimiter"`
	NullFormat               *string                 `json:"nullFormat"`
	DateFormat               string                  `json:"dateFormat"`
	Format                   string                  `json:"format"`
	Compress                 string                  `json:"compress"`
	Header                   []string                `json:"header"`
	Column                   []fileformat.ColumnSpec `json:"column"`
	SkipTrash                config.FlexBool         `json:"skipTrash"`
}

type Writer struct {
	jobID          string
	connCfg        hdfsConnConfig
	openFS         func(hdfsConnConfig) (hdfsFS, error)
	fs             hdfsFS
	dirPath        string
	fileName       string
	fileType       string
	writeMode      string
	skipTrash      bool
	fieldDelimiter string
	nullFormat     string
	dateLayout     string
	compress       string
	headerLine     string
	columns        []fileformat.ColumnSpec
	stagingDir     string
	committed      bool
	schema         *columnar.Schema
	emptyMu        sync.Mutex
	emptySplits    map[string]bool
	namer          *fileformat.SplitFileNamer
	logger         spi.Logger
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
	var p writerRawParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse hdfswriter parameter: %w", err)
	}
	w.jobID = jobID

	user := p.Username
	if user == "" {
		user = p.HadoopUser
	}
	cfg, err := parseHDFSConfig(p.DefaultFS, user, p.HdfsSitePath, p.HadoopConfig)
	if err != nil {
		return fmt.Errorf("hdfswriter: %w", err)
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
			return fmt.Errorf("hdfswriter: %w", err)
		}
	}
	w.connCfg = cfg
	if w.openFS == nil {
		w.openFS = openHDFS
	}

	ft, err := validateFileType(p.FileType)
	if err != nil {
		return fmt.Errorf("hdfswriter: %w", err)
	}
	w.fileType = ft

	w.dirPath = strings.TrimSpace(p.Path)
	w.fileName = strings.TrimSpace(p.FileName)
	if w.dirPath == "" {
		return fmt.Errorf("hdfswriter: path is required")
	}
	if w.fileName == "" {
		return fmt.Errorf("hdfswriter: fileName is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("hdfswriter: unsupported writeMode %q", p.WriteMode)
	}

	w.fieldDelimiter = p.FieldDelimiter
	if w.fieldDelimiter == "" {
		w.fieldDelimiter = ","
	}
	if p.NullFormat != nil {
		w.nullFormat = *p.NullFormat
	}
	df := p.DateFormat
	if df == "" {
		df = p.Format
	}
	w.dateLayout = javaDateFormatToGo(df)

	normComp, err := fileformat.NormalizeCompress(p.Compress)
	if err != nil {
		return fmt.Errorf("hdfswriter: %w", err)
	}
	w.compress = normComp
	w.skipTrash = p.SkipTrash.Bool()
	if len(p.Header) > 0 {
		w.headerLine = strings.Join(p.Header, w.fieldDelimiter) + "\n"
	}
	w.columns = p.Column
	return nil
}

func (w *Writer) ensureFS() (hdfsFS, error) {
	if w.fs != nil {
		return w.fs, nil
	}
	fs, err := w.openFS(w.connCfg)
	if err != nil {
		return nil, err
	}
	w.fs = fs
	return fs, nil
}

func (w *Writer) outputFileName(splitID string) string {
	var defaultExt string
	switch w.fileType {
	case "CSV":
		defaultExt = ".csv"
	case "PARQUET":
		defaultExt = ".parquet"
	case "ORC":
		defaultExt = ".orc"
	default:
		defaultExt = ".txt"
	}
	var compressExt string
	if w.fileType != "PARQUET" && w.fileType != "ORC" {
		compressExt = fileformat.CompressExt(w.compress)
	}
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.fileName, defaultExt, compressExt)
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	w.schema = schema
	w.namer = fileformat.NewSplitFileNamer()
	w.committed = false
	fs, err := w.ensureFS()
	if err != nil {
		return fmt.Errorf("hdfswriter: %w", err)
	}

	if info, err := fs.Stat(w.dirPath); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("hdfswriter: path %s exists and is not a directory", w.dirPath)
		}
		if w.writeMode == "nonconflict" {
			infos, err := fs.ReadDir(w.dirPath)
			if err != nil {
				return fmt.Errorf("hdfswriter: list %s: %w", w.dirPath, err)
			}
			var existing []string
			for _, entry := range infos {
				if strings.HasPrefix(entry.Name(), ".") {
					continue
				}
				existing = append(existing, entry.Name())
			}
			if len(existing) > 0 {
				return fmt.Errorf("hdfswriter: directory %s is not empty in nonConflict mode (existing: %s)", w.dirPath, strings.Join(existing, ","))
			}
		}
	} else if os.IsNotExist(err) {
		if err := fs.MkdirAll(w.dirPath, 0o755); err != nil {
			return fmt.Errorf("hdfswriter: mkdir %s: %w", w.dirPath, err)
		}
	} else {
		return fmt.Errorf("hdfswriter: stat %s: %w", w.dirPath, err)
	}

	// Existing data for overwrite/truncate is cleaned in CommitJob after all
	// splits finish writing to the hidden staging directory, matching Java HdfsWriter.
	w.stagingDir = joinHDFSPath(w.connCfg.IsLocal, w.dirPath, ".staging-"+w.jobID)
	if err := fs.MkdirAll(w.stagingDir, 0o755); err != nil {
		return fmt.Errorf("hdfswriter: create staging dir: %w", err)
	}
	w.log().Info("hdfswriter", "prepared dir=%s fileType=%s compress=%s writeMode=%s skipTrash=%v",
		w.dirPath, w.fileType, w.compress, w.writeMode, w.skipTrash)
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	fs, err := w.ensureFS()
	if err != nil {
		return nil, fmt.Errorf("hdfswriter: %w", err)
	}
	name := w.outputFileName(splitID)
	tmpPath := joinHDFSPath(w.connCfg.IsLocal, w.stagingDir, name+".tmp")
	finalPath := joinHDFSPath(w.connCfg.IsLocal, w.stagingDir, name)

	f, err := fs.Create(tmpPath)
	if err != nil {
		return nil, fmt.Errorf("hdfswriter: create %s: %w", tmpPath, err)
	}
	bw := bufio.NewWriterSize(f, 256*1024)
	if w.fileType == "PARQUET" {
		pw, err := fileformat.NewParquetWriterWithColumns(bw, w.schema, w.compress, w.columns)
		if err != nil {
			_ = f.Close()
			_ = fs.Remove(tmpPath)
			return nil, fmt.Errorf("hdfswriter: %w", err)
		}
		return &splitWriter{
			parent:    w,
			splitID:   splitID,
			fs:        fs,
			file:      f,
			bw:        bw,
			pqWriter:  pw,
			tmpPath:   tmpPath,
			finalPath: finalPath,
		}, nil
	}
	if w.fileType == "ORC" {
		ow, err := fileformat.NewORCWriterWithColumns(bw, w.schema, w.compress, w.columns)
		if err != nil {
			_ = f.Close()
			_ = fs.Remove(tmpPath)
			return nil, fmt.Errorf("hdfswriter: %w", err)
		}
		return &splitWriter{
			parent:    w,
			splitID:   splitID,
			fs:        fs,
			file:      f,
			bw:        bw,
			orcWriter: ow,
			tmpPath:   tmpPath,
			finalPath: finalPath,
		}, nil
	}

	var (
		out  io.Writer = bw
		comp io.WriteCloser
	)
	if w.compress != "" {
		cw, err := fileformat.WrapWriter(bw, w.compress)
		if err != nil {
			_ = f.Close()
			_ = fs.Remove(tmpPath)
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
			_ = fs.Remove(tmpPath)
			return nil, err
		}
	}
	return &splitWriter{
		parent:    w,
		splitID:   splitID,
		fs:        fs,
		file:      f,
		bw:        bw,
		comp:      comp,
		out:       out,
		tmpPath:   tmpPath,
		finalPath: finalPath,
		buf:       make([]byte, 0, 64*1024),
	}, nil
}

func (w *Writer) markEmptySplit(splitID string) {
	w.emptyMu.Lock()
	if w.emptySplits == nil {
		w.emptySplits = make(map[string]bool)
	}
	w.emptySplits[splitID] = true
	w.emptyMu.Unlock()
}

func (w *Writer) isEmptySplit(splitID string) bool {
	w.emptyMu.Lock()
	defer w.emptyMu.Unlock()
	return w.emptySplits[splitID]
}

func (w *Writer) cleanTargetDir(fs hdfsFS) (int, error) {
	infos, err := fs.ReadDir(w.dirPath)
	if err != nil {
		return 0, fmt.Errorf("hdfswriter: list %s: %w", w.dirPath, err)
	}
	cleaned := 0
	for _, entry := range infos {
		// Skip hidden entries (including our own .staging-<jobID> directory).
		if strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		entryPath := joinHDFSPath(w.connCfg.IsLocal, w.dirPath, entry.Name())
		if !w.skipTrash {
			moved, err := fs.MoveToTrash(entryPath)
			if err != nil {
				return cleaned, fmt.Errorf("hdfswriter: move %s to trash: %w", entryPath, err)
			}
			if moved {
				w.log().Debug("hdfswriter", "moved existing %s to trash", entryPath)
				cleaned++
				continue
			}
		}
		if err := fs.Remove(entryPath); err != nil {
			return cleaned, fmt.Errorf("hdfswriter: delete existing %s: %w", entryPath, err)
		}
		w.log().Debug("hdfswriter", "deleted existing %s", entryPath)
		cleaned++
	}
	return cleaned, nil
}

func (w *Writer) CommitJob(_ context.Context, splitIDs []string) error {
	fs, err := w.ensureFS()
	if err != nil {
		return fmt.Errorf("hdfswriter: %w", err)
	}

	cleaned := 0
	if w.writeMode == "overwrite" || w.writeMode == "truncate" {
		cleaned, err = w.cleanTargetDir(fs)
		if err != nil {
			return err
		}
	}

	published := 0
	skipped := 0
	for _, id := range splitIDs {
		if w.isEmptySplit(id) {
			skipped++
			continue
		}
		name := w.outputFileName(id)
		src := joinHDFSPath(w.connCfg.IsLocal, w.stagingDir, name)
		dst := joinHDFSPath(w.connCfg.IsLocal, w.dirPath, name)
		if _, statErr := fs.Stat(dst); statErr == nil {
			return fmt.Errorf("hdfswriter: refusing to publish %s: destination %s already exists", src, dst)
		} else if !os.IsNotExist(statErr) {
			return fmt.Errorf("hdfswriter: stat destination %s: %w", dst, statErr)
		}
		if err := fs.Rename(src, dst); err != nil {
			if os.IsNotExist(err) {
				skipped++
				continue
			}
			return fmt.Errorf("hdfswriter: publish %s -> %s: %w", src, dst, err)
		}
		w.log().Debug("hdfswriter", "published %s", dst)
		published++
	}
	if w.stagingDir != "" {
		if err := fs.Remove(w.stagingDir); err != nil && !os.IsNotExist(err) {
			w.log().Warn("hdfswriter", "failed to remove staging dir %s: %v", w.stagingDir, err)
		}
		w.stagingDir = ""
	}
	w.committed = true
	w.log().Info("hdfswriter", "published %d file(s) to %s (cleaned %d existing, skipped %d empty split(s))", published, w.dirPath, cleaned, skipped)
	return nil
}

func (w *Writer) Close() error {
	if w.fs != nil {
		if !w.committed && w.stagingDir != "" {
			if err := w.fs.Remove(w.stagingDir); err != nil && !os.IsNotExist(err) {
				w.log().Warn("hdfswriter", "failed to clean staging dir %s on close: %v", w.stagingDir, err)
			}
			w.stagingDir = ""
		}
		err := w.fs.Close()
		w.fs = nil
		return err
	}
	return nil
}

type splitWriter struct {
	parent      *Writer
	splitID     string
	fs          hdfsFS
	file        io.WriteCloser
	bw          *bufio.Writer
	comp        io.WriteCloser
	pqWriter    *fileformat.ParquetWriter
	orcWriter   *fileformat.ORCWriter
	out         io.Writer
	tmpPath     string
	finalPath   string
	buf         []byte
	rowsWritten int64
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	s.rowsWritten += int64(batch.NumRows)
	if s.pqWriter != nil {
		return s.pqWriter.WriteBatch(batch)
	}
	if s.orcWriter != nil {
		return s.orcWriter.WriteBatch(batch)
	}
	delim := s.parent.fieldDelimiter
	nullFmt := s.parent.nullFormat
	dateLayout := s.parent.dateLayout
	isCSV := s.parent.fileType == "CSV"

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
	// Skip publishing 0-row splits (e.g. empty IS NULL or sparse key range slices)
	// so HDFS/Hive directories never accumulate empty files.
	if s.rowsWritten == 0 {
		_ = s.Abort(context.Background())
		s.parent.markEmptySplit(s.splitID)
		s.parent.log().Debug("hdfswriter", "split=%s wrote 0 rows; discarded empty file", s.splitID)
		return nil
	}
	if s.pqWriter != nil {
		if err := s.pqWriter.Close(); err != nil {
			_ = s.file.Close()
			return err
		}
	}
	if s.orcWriter != nil {
		if err := s.orcWriter.Close(); err != nil {
			_ = s.file.Close()
			return err
		}
	}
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
	return s.fs.Rename(s.tmpPath, s.finalPath)
}

func (s *splitWriter) Abort(_ context.Context) error {
	if s.pqWriter != nil {
		_ = s.pqWriter.Close()
	}
	if s.orcWriter != nil {
		_ = s.orcWriter.Close()
	}
	if s.comp != nil {
		_ = s.comp.Close()
	}
	_ = s.file.Close()
	if s.tmpPath != "" {
		_ = s.fs.Remove(s.tmpPath)
	}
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
			dst = strconv.AppendFloat(dst, col.Float64s[row], 'f', -1, 64)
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
