package fileformat

import (
	"compress/gzip"
	"fmt"
	"io"
	"strings"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// NormalizeCompress validates and normalizes a compression codec name.
// Supported codecs: ""/"none", "gzip"/"gz"/"zlib", "snappy", "zstd"/"zst", "lz4".
func NormalizeCompress(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "none", "uncompressed":
		return "", nil
	case "gzip", "gz", "zlib":
		// "zlib" is the conventional ORC/Parquet configuration name for the
		// DEFLATE/gzip codec family.
		return "gzip", nil
	case "snappy":
		return "snappy", nil
	case "zstd", "zst":
		return "zstd", nil
	case "lz4", "lz4_raw":
		return "lz4", nil
	default:
		return "", fmt.Errorf("unsupported compression %q (supported: gzip/zlib, snappy, zstd, lz4)", raw)
	}
}

// CompressExt returns the conventional filename suffix for a normalized codec.
func CompressExt(codec string) string {
	switch codec {
	case "gzip":
		return ".gz"
	case "snappy":
		return ".snappy"
	case "zstd":
		return ".zst"
	case "lz4":
		return ".lz4"
	default:
		return ""
	}
}

// DetectCompressFromPath infers a compression codec from the file extension
// when explicit compress is empty.
func DetectCompressFromPath(explicit, filePath string) string {
	if explicit != "" {
		return explicit
	}
	lower := strings.ToLower(filePath)
	switch {
	case strings.HasSuffix(lower, ".gz"), strings.HasSuffix(lower, ".gzip"):
		return "gzip"
	case strings.HasSuffix(lower, ".snappy"), strings.HasSuffix(lower, ".sz"):
		return "snappy"
	case strings.HasSuffix(lower, ".zst"), strings.HasSuffix(lower, ".zstd"):
		return "zstd"
	case strings.HasSuffix(lower, ".lz4"):
		return "lz4"
	default:
		return ""
	}
}

// WrapReader wraps r with a streaming decompressor matching codec or filePath.
// Closing the returned ReadCloser closes both the decompressor and r.
func WrapReader(r io.ReadCloser, compress, filePath string) (io.ReadCloser, error) {
	codec, err := NormalizeCompress(compress)
	if err != nil {
		return nil, err
	}
	codec = DetectCompressFromPath(codec, filePath)
	switch codec {
	case "":
		return r, nil
	case "gzip":
		gr, err := gzip.NewReader(r)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		return &chainedReadCloser{Reader: gr, closers: []io.Closer{gr, r}}, nil
	case "snappy":
		sr := snappy.NewReader(r)
		return &chainedReadCloser{Reader: sr, closers: []io.Closer{r}}, nil
	case "zstd":
		zr, err := zstd.NewReader(r)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		return &zstdReadCloser{dec: zr, underlying: r}, nil
	case "lz4":
		lr := lz4.NewReader(r)
		return &chainedReadCloser{Reader: lr, closers: []io.Closer{r}}, nil
	default:
		return nil, fmt.Errorf("unsupported compression %q", codec)
	}
}

// WrapWriter wraps w with a streaming compressor. Callers must Close the
// returned WriteCloser to flush compressed trailers; closing does NOT close w.
func WrapWriter(w io.Writer, compress string) (io.WriteCloser, error) {
	codec, err := NormalizeCompress(compress)
	if err != nil {
		return nil, err
	}
	switch codec {
	case "":
		return nopWriteCloser{Writer: w}, nil
	case "gzip":
		return gzip.NewWriter(w), nil
	case "snappy":
		return snappy.NewBufferedWriter(w), nil
	case "zstd":
		return zstd.NewWriter(w)
	case "lz4":
		return lz4.NewWriter(w), nil
	default:
		return nil, fmt.Errorf("unsupported compression %q", codec)
	}
}

type chainedReadCloser struct {
	io.Reader
	closers []io.Closer
}

func (c *chainedReadCloser) Close() error {
	var firstErr error
	for _, cl := range c.closers {
		if err := cl.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type zstdReadCloser struct {
	dec        *zstd.Decoder
	underlying io.Closer
}

func (z *zstdReadCloser) Read(p []byte) (int, error) { return z.dec.Read(p) }
func (z *zstdReadCloser) Close() error {
	z.dec.Close()
	return z.underlying.Close()
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }
