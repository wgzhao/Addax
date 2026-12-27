package s3plugin

import (
	"bufio"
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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/config"
	"github.com/wgzhao/addax/internal/fileformat"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterWriter("s3writer", func() spi.Writer {
		return &Writer{}
	})
}

type writerRawParam struct {
	Endpoint               string           `json:"endpoint"`
	Region                 string           `json:"region"`
	AccessID               string           `json:"accessId"`
	AccessKeyID            string           `json:"accessKeyId"`
	AccessKey              string           `json:"accessKey"`
	SecretAccessKey        string           `json:"secretAccessKey"`
	SessionToken           string           `json:"sessionToken"`
	PathStyleAccessEnabled *config.FlexBool `json:"pathStyleAccessEnabled"`
	ForcePathStyle         *config.FlexBool `json:"forcePathStyle"`
	Bucket                 string           `json:"bucket"`
	Object                 string           `json:"object"`
	FileName               string           `json:"fileName"`
	WriteMode              string           `json:"writeMode"`
	FieldDelimiter         string           `json:"fieldDelimiter"`
	FileFormat             string           `json:"fileFormat"`
	NullFormat             *string          `json:"nullFormat"`
	DateFormat             string           `json:"dateFormat"`
	Format                 string           `json:"format"`
	Compress               string           `json:"compress"`
	Header                 []string         `json:"header"`
}

type Writer struct {
	client         *s3.Client
	bucket         string
	objectBase     string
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
		return fmt.Errorf("parse s3writer parameter: %w", err)
	}
	w.bucket = strings.TrimSpace(p.Bucket)
	if w.bucket == "" {
		return fmt.Errorf("s3writer: bucket is required")
	}
	w.objectBase = strings.TrimPrefix(firstNonEmpty(p.Object, p.FileName), "/")
	if w.objectBase == "" {
		return fmt.Errorf("s3writer: object is required")
	}

	w.writeMode = strings.ToLower(strings.TrimSpace(p.WriteMode))
	if w.writeMode == "" {
		w.writeMode = "truncate"
	}
	switch w.writeMode {
	case "truncate", "overwrite", "append", "nonconflict":
	default:
		return fmt.Errorf("s3writer: unsupported writeMode %q", p.WriteMode)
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

	normComp, err := fileformat.NormalizeCompress(p.Compress)
	if err != nil {
		return fmt.Errorf("s3writer: %w", err)
	}
	w.compress = normComp
	if len(p.Header) > 0 {
		w.headerLine = strings.Join(p.Header, w.fieldDelimiter) + "\n"
	}

	pathStyle := p.PathStyleAccessEnabled
	if pathStyle == nil {
		pathStyle = p.ForcePathStyle
	}
	client, err := newS3Client(context.Background(), s3ConnConfig{
		Endpoint:               p.Endpoint,
		Region:                 p.Region,
		AccessID:               firstNonEmpty(p.AccessID, p.AccessKeyID),
		AccessKey:              firstNonEmpty(p.AccessKey, p.SecretAccessKey),
		SessionToken:           p.SessionToken,
		PathStyleAccessEnabled: pathStyle.BoolPtr(),
	})
	if err != nil {
		return fmt.Errorf("s3writer: %w", err)
	}
	w.client = client
	w.namer = fileformat.NewSplitFileNamer()
	return nil
}

func (w *Writer) objectPrefix() string {
	ext := path.Ext(w.objectBase)
	if ext != "" {
		return strings.TrimSuffix(w.objectBase, ext) + "_"
	}
	return w.objectBase + "_"
}

func (w *Writer) outputKey(splitID string) string {
	if w.namer == nil {
		w.namer = fileformat.NewSplitFileNamer()
	}
	return w.namer.Name(splitID, w.objectBase, "."+w.fileFormat, fileformat.CompressExt(w.compress))
}

func (w *Writer) Prepare(ctx context.Context, _ *columnar.Schema) error {
	if w.writeMode == "append" {
		return nil
	}
	prefix := w.objectPrefix()
	pager := s3.NewListObjectsV2Paginator(w.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(w.bucket),
		Prefix: aws.String(prefix),
	})
	var toDelete []types.ObjectIdentifier
	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("s3writer: list existing objects with prefix %q: %w", prefix, err)
		}
		for _, obj := range page.Contents {
			if w.writeMode == "nonconflict" {
				return fmt.Errorf("s3writer: object %q already exists in bucket %q in nonConflict mode", aws.ToString(obj.Key), w.bucket)
			}
			toDelete = append(toDelete, types.ObjectIdentifier{Key: obj.Key})
		}
	}
	for i := 0; i < len(toDelete); i += 1000 {
		end := min(i+1000, len(toDelete))
		_, err := w.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(w.bucket),
			Delete: &types.Delete{Objects: toDelete[i:end], Quiet: aws.Bool(true)},
		})
		if err != nil {
			return fmt.Errorf("s3writer: delete existing objects: %w", err)
		}
	}
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, splitID string) (spi.SplitWriter, error) {
	tmpFile, err := os.CreateTemp("", "addax-s3-split-*")
	if err != nil {
		return nil, fmt.Errorf("s3writer: create temp spool file: %w", err)
	}
	bw := bufio.NewWriterSize(tmpFile, 256*1024)
	var (
		out  io.Writer = bw
		comp io.WriteCloser
	)
	if w.compress != "" {
		cw, err := fileformat.WrapWriter(bw, w.compress)
		if err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpFile.Name())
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
			_ = tmpFile.Close()
			_ = os.Remove(tmpFile.Name())
			return nil, err
		}
	}
	return &splitWriter{
		parent:  w,
		key:     w.outputKey(splitID),
		tmpFile: tmpFile,
		bw:      bw,
		comp:    comp,
		out:     out,
		buf:     make([]byte, 0, 64*1024),
	}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	return nil
}

type splitWriter struct {
	parent      *Writer
	key         string
	tmpFile     *os.File
	bw          *bufio.Writer
	comp        io.WriteCloser
	out         io.Writer
	buf         []byte
	rowsWritten int64
}

func (s *splitWriter) WriteBatch(_ context.Context, batch *columnar.Batch) error {
	if batch.NumRows == 0 {
		return nil
	}
	s.rowsWritten += int64(batch.NumRows)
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

func (s *splitWriter) Commit(ctx context.Context) error {
	tmpName := s.tmpFile.Name()
	defer os.Remove(tmpName)

	// Skip uploading 0-row splits so S3 buckets do not accumulate empty objects.
	if s.rowsWritten == 0 {
		if s.comp != nil {
			_ = s.comp.Close()
		}
		_ = s.tmpFile.Close()
		return nil
	}

	if s.comp != nil {
		if err := s.comp.Close(); err != nil {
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

	_, err := s.parent.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.parent.bucket),
		Key:    aws.String(s.key),
		Body:   s.tmpFile,
	})
	if err != nil {
		return fmt.Errorf("s3writer: put s3://%s/%s: %w", s.parent.bucket, s.key, err)
	}
	return nil
}

func (s *splitWriter) Abort(_ context.Context) error {
	if s.comp != nil {
		_ = s.comp.Close()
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
