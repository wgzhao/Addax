package worker

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/wgzhao/addax/internal/workerproto"
)

var (
	progressLineRe = regexp.MustCompile(
		`splits=(\d+)/(\d+)\s+\([^)]+\)\s+\|\s+rows=(\d+)\s+\(failed=(\d+)\)\s+\|\s+([0-9.]+)\s+MB\s+\|\s+([0-9.]+)\s+rec/s\s+\|\s+([0-9.]+)\s+MB/s`,
	)
	summarySplitsRe = regexp.MustCompile(`^Splits\s*:\s*(\d+)`)
	summaryBytesRe  = regexp.MustCompile(`^Total\s+bytes\s*:\s*(\d+)`)
	summaryRowsRe   = regexp.MustCompile(`^Number of rec\s*:\s*(\d+)`)
	summaryFailedRe = regexp.MustCompile(`^Failed record\s*:\s*(\d+)`)
	summaryRPSRe    = regexp.MustCompile(`^Average\s+rps\s*:\s*([0-9.]+)rec/s`)
	summaryBPSRe    = regexp.MustCompile(`^Average\s+bps\s*:\s*([0-9.]+)MB/s`)
)

// parseMetricsLine updates m in place when line contains structured progress or
// summary statistics emitted by the Addax engine. Returns true if m changed.
func parseMetricsLine(line string, m *workerproto.ExecMetrics) bool {
	if m == nil {
		return false
	}
	if match := progressLineRe.FindStringSubmatch(line); match != nil {
		m.SplitsDone, _ = strconv.ParseInt(match[1], 10, 64)
		m.SplitsTotal, _ = strconv.ParseInt(match[2], 10, 64)
		m.TotalRows, _ = strconv.ParseInt(match[3], 10, 64)
		m.FailedRows, _ = strconv.ParseInt(match[4], 10, 64)
		if mb, err := strconv.ParseFloat(match[5], 64); err == nil {
			m.TotalBytes = int64(mb * 1024 * 1024)
		}
		m.RowsPerSec, _ = strconv.ParseFloat(match[6], 64)
		m.MBPerSec, _ = strconv.ParseFloat(match[7], 64)
		return true
	}

	trimmed := strings.TrimSpace(line)
	switch {
	case summarySplitsRe.MatchString(trimmed):
		if match := summarySplitsRe.FindStringSubmatch(trimmed); match != nil {
			total, _ := strconv.ParseInt(match[1], 10, 64)
			m.SplitsTotal = total
			m.SplitsDone = total
			return true
		}
	case summaryBytesRe.MatchString(trimmed):
		if match := summaryBytesRe.FindStringSubmatch(trimmed); match != nil {
			m.TotalBytes, _ = strconv.ParseInt(match[1], 10, 64)
			return true
		}
	case summaryRowsRe.MatchString(trimmed):
		if match := summaryRowsRe.FindStringSubmatch(trimmed); match != nil {
			m.TotalRows, _ = strconv.ParseInt(match[1], 10, 64)
			return true
		}
	case summaryFailedRe.MatchString(trimmed):
		if match := summaryFailedRe.FindStringSubmatch(trimmed); match != nil {
			m.FailedRows, _ = strconv.ParseInt(match[1], 10, 64)
			return true
		}
	case summaryRPSRe.MatchString(trimmed):
		if match := summaryRPSRe.FindStringSubmatch(trimmed); match != nil {
			m.RowsPerSec, _ = strconv.ParseFloat(match[1], 64)
			return true
		}
	case summaryBPSRe.MatchString(trimmed):
		if match := summaryBPSRe.FindStringSubmatch(trimmed); match != nil {
			m.MBPerSec, _ = strconv.ParseFloat(match[1], 64)
			return true
		}
	}
	return false
}
