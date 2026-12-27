package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/wgzhao/addax/internal/config"
)

// reportPayload mirrors Java Addax JobContainer's statistic payload so
// addax-admin can ingest Go engine runs without any server-side changes.
type reportPayload struct {
	StartTimeStamp       int64  `json:"startTimeStamp"`
	EndTimeStamp         int64  `json:"endTimeStamp"`
	TotalCosts           int64  `json:"totalCosts"`
	TotalBytes           int64  `json:"totalBytes"`
	ByteSpeedPerSecond   int64  `json:"byteSpeedPerSecond"`
	RecordSpeedPerSecond int64  `json:"recordSpeedPerSecond"`
	TotalReadRecords     int64  `json:"totalReadRecords"`
	TotalErrorRecords    int64  `json:"totalErrorRecords"`
	JobName              string `json:"jobName"`
	JobContent           string `json:"jobContent"`
}

func resolveReportJobName(explicit string, cfg *config.JobConfig) string {
	if s := strings.TrimSpace(explicit); s != "" {
		return s
	}
	if s := strings.TrimSpace(os.Getenv("ADDAX_JOB_NAME")); s != "" {
		return s
	}
	if cfg != nil && len(cfg.Job.Content) > 0 {
		var writerParam struct {
			Path string `json:"path"`
		}
		if err := json.Unmarshal(cfg.Job.Content[0].Writer.Parameter, &writerParam); err == nil {
			if p := strings.TrimSpace(writerParam.Path); p != "" {
				parts := strings.Split(p, "/")
				if len(parts) >= 4 && parts[2] != "" && parts[3] != "" {
					return parts[2] + "." + parts[3]
				}
			}
		}
	}
	return "jobName"
}

func buildReportPayload(cfg *config.JobConfig, opts Options, stats *Stats) reportPayload {
	totalCosts := int64(stats.Duration.Seconds())
	divSecs := totalCosts
	if divSecs <= 0 {
		divSecs = 1
	}
	return reportPayload{
		StartTimeStamp:       stats.StartTime.Unix(),
		EndTimeStamp:         stats.EndTime.Unix(),
		TotalCosts:           totalCosts,
		TotalBytes:           stats.TotalBytes,
		ByteSpeedPerSecond:   stats.TotalBytes / divSecs,
		RecordSpeedPerSecond: stats.TotalRows / divSecs,
		TotalReadRecords:     stats.TotalRows + stats.FailedRows,
		TotalErrorRecords:    stats.FailedRows,
		JobName:              resolveReportJobName(opts.JobName, cfg),
		JobContent:           config.RedactedJSON(cfg),
	}
}

func reportJobStatistics(ctx context.Context, cfg *config.JobConfig, opts Options, stats *Stats, logger *jobLogger) {
	if cfg == nil || cfg.Core == nil {
		return
	}
	reportURL := strings.TrimSpace(cfg.Core.Core.Server.Address)
	if reportURL == "" {
		return
	}

	timeoutSec := cfg.Core.Core.Server.Timeout
	if timeoutSec <= 0 {
		timeoutSec = 5
	}
	timeout := time.Duration(timeoutSec) * time.Second

	payload := buildReportPayload(cfg, opts, stats)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		logger.Warn("report", "failed to marshal job statistics: %v", err)
		return
	}
	body := bytes.TrimRight(buf.Bytes(), "\n")

	logger.Info("report", "uploading job statistics to %s", reportURL)
	logger.Debug("report", "payload: %s", string(body))

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, reportURL, bytes.NewReader(body))
	if err != nil {
		logger.Warn("report", "failed to create report request for %s: %v", reportURL, err)
		return
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: timeout}
	resp, err := client.Do(req)
	if err != nil {
		logger.Warn("report", "failed to upload job statistics to %s: %v", reportURL, err)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusOK {
		logger.Info("report", "job statistics uploaded successfully")
	} else {
		logger.Warn("report", "failed to upload job statistics to %s: status=%d", reportURL, resp.StatusCode)
	}
}
