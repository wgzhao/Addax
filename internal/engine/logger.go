package engine

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// LogLevel controls runtime log verbosity. Zero value is LevelInfo so
// engine.Options{} defaults to INFO without extra initialization.
type LogLevel int

const (
	LevelDebug LogLevel = -1
	LevelInfo  LogLevel = 0
	LevelWarn  LogLevel = 1
	LevelError LogLevel = 2
	LevelOff   LogLevel = 3
)

func (l LogLevel) String() string {
	switch l {
	case LevelDebug:
		return "debug"
	case LevelInfo:
		return "info"
	case LevelWarn:
		return "warn"
	case LevelError:
		return "error"
	case LevelOff:
		return "off"
	default:
		return "info"
	}
}

// ParseLogLevel parses a case-insensitive log level string. Empty string defaults to LevelInfo.
func ParseLogLevel(s string) (LogLevel, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return LevelInfo, nil
	case "debug", "trace", "all":
		return LevelDebug, nil
	case "warn", "warning":
		return LevelWarn, nil
	case "error":
		return LevelError, nil
	case "off", "none":
		return LevelOff, nil
	default:
		return LevelInfo, fmt.Errorf("unsupported log level %q (supported: debug, info, warn, error, off)", s)
	}
}

const addaxBanner = `
  ___      _     _            
 / _ \    | |   | |           
/ /_\ \ __| | __| | __ ___  __
|  _  |/ _` + "`" + ` |/ _` + "`" + ` |/ _` + "`" + ` \ \/ /
| | | | (_| | (_| | (_| |>  < 
\_| |_/\__,_|\__,_|\__,_/_/\_\
:: Addax version ::    (%s)`

// jobLogger emits concise, timestamped runtime logs with high signal-to-noise.
type jobLogger struct {
	mu    sync.Mutex
	w     io.Writer
	level LogLevel
	quiet bool
}

func newJobLogger(w io.Writer, level LogLevel, quiet bool) *jobLogger {
	return &jobLogger{w: w, level: level, quiet: quiet}
}

func (l *jobLogger) Enabled(lvl LogLevel) bool {
	return l != nil && !l.quiet && l.w != nil && lvl >= l.level
}

func (l *jobLogger) logf(lvl LogLevel, label, component, format string, args ...any) {
	if !l.Enabled(lvl) {
		return
	}
	msg := fmt.Sprintf(format, args...)
	ts := time.Now().Format("2006-01-02 15:04:05.000")
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.w, "%s %-5s %-10s - %s\n", ts, label, component, msg)
}

func (l *jobLogger) Debug(component, format string, args ...any) {
	l.logf(LevelDebug, "DEBUG", component, format, args...)
}

func (l *jobLogger) Info(component, format string, args ...any) {
	l.logf(LevelInfo, "INFO", component, format, args...)
}

func (l *jobLogger) Warn(component, format string, args ...any) {
	l.logf(LevelWarn, "WARN", component, format, args...)
}

func (l *jobLogger) Error(component, format string, args ...any) {
	l.logf(LevelError, "ERROR", component, format, args...)
}

func (l *jobLogger) PrintBanner(version string) {
	if version == "" {
		version = "next-dev"
	}
	l.Info("addax", addaxBanner, version)
}

func (l *jobLogger) PrintRedactedJob(redactedJSON string) {
	l.Info("config", "resolved job configuration (secrets masked):\n%s\n", redactedJSON)
}

func (l *jobLogger) PrintSummary(s *Stats) {
	if l == nil || l.quiet || l.w == nil {
		return
	}
	const timeLayout = "2006-01-02 15:04:05"
	tookStr := fmt.Sprintf("%.3fs", s.Duration.Seconds())
	bpsStr := fmt.Sprintf("%.2fMB/s", s.MBPerSec)
	rpsStr := fmt.Sprintf("%.0frec/s", s.RowsPerSec)
	memStr := fmt.Sprintf("%.2fMB/%.2fMB (gc=%d)", s.HeapAllocMB, s.SysMemMB, s.NumGC)
	splitStr := fmt.Sprintf("%d (exec=%d skip=%d)", s.TotalSplits, s.ExecutedSplits, s.SkippedSplits)
	waitWriterStr := fmt.Sprintf("%.3fs", s.WaitWriterTime.Seconds())
	waitReaderStr := fmt.Sprintf("%.3fs", s.WaitReaderTime.Seconds())

	summary := fmt.Sprintf("\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19d\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19s\n"+
		"%-25s : %19d\n"+
		"%-25s : %19d",
		"Splits", splitStr,
		"Memory (heap/sys)", memStr,
		"Job start  at", s.StartTime.Format(timeLayout),
		"Job end    at", s.EndTime.Format(timeLayout),
		"Job took secs", tookStr,
		"Total   bytes", s.TotalBytes,
		"Average   bps", bpsStr,
		"Average   rps", rpsStr,
		"Wait writer", waitWriterStr,
		"Wait reader", waitReaderStr,
		"Number of rec", s.TotalRows,
		"Failed record", s.FailedRows,
	)
	l.Info("summary", "%s", summary)
}
