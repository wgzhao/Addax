package api

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"

	"github.com/wgzhao/addax/internal/exitcode"
	"github.com/wgzhao/addax/internal/server/store"
)

var (
	reFailureTS     = regexp.MustCompile(`(?i)\d{4}-\d{2}-\d{2}[t ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:z|[+-]\d{2}:?\d{2})?`)
	reFailureUUID   = regexp.MustCompile(`(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	reFailureIP     = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b`)
	reFailureHexID  = regexp.MustCompile(`\b(?:exec|col|ds|job|fb|sc|ff|ae|ad)-[0-9a-fA-F]{4,}\b`)
	reFailureNumber = regexp.MustCompile(`\b\d+\b`)
	reFailureSpaces = regexp.MustCompile(`\s+`)
)

// ClassifiedFailure holds normalized stage, category, fingerprint, summary, and
// detail extracted from an execution error and log tail.
type ClassifiedFailure struct {
	Stage       string
	Category    string
	Fingerprint string
	Summary     string
	Detail      string
}

// ClassifyFailure derives a deterministic fingerprint and taxonomy for Error
// Center aggregation using text heuristics when no structured exit code is supplied.
func ClassifyFailure(stage, errMsg, logTail string) ClassifiedFailure {
	return ClassifyFailureWithExitCode(0, stage, errMsg, logTail)
}

// ClassifyFailureWithExitCode prefers the deterministic Addax exit code mapping
// when a known specific exit code is provided, and falls back to keyword
// inference for legacy workers or unclassified codes (0, 1, or unknown values).
func ClassifyFailureWithExitCode(exitCode int, stage, errMsg, logTail string) ClassifiedFailure {
	stage = strings.ToUpper(strings.TrimSpace(stage))
	mappedStage, mappedCategory, ok := failureTaxonomyFromExitCode(exitCode)

	summary := extractFailureSummary(errMsg, logTail)
	var category string
	if ok {
		if stage == "" {
			stage = mappedStage
		}
		category = mappedCategory
	} else {
		if stage == "" {
			stage = inferFailureStage(errMsg, logTail)
		}
		category = inferFailureCategory(summary, logTail)
	}
	norm := normalizeForFingerprint(summary)

	h := sha256.Sum256([]byte(stage + "|" + category + "|" + norm))
	fp := hex.EncodeToString(h[:])[:16]

	detail := strings.TrimSpace(logTail)
	if detail == "" {
		detail = strings.TrimSpace(errMsg)
	}
	if len(detail) > 8192 {
		detail = detail[len(detail)-8192:]
	}

	return ClassifiedFailure{
		Stage:       stage,
		Category:    category,
		Fingerprint: fp,
		Summary:     summary,
		Detail:      detail,
	}
}

func failureTaxonomyFromExitCode(code int) (stage, category string, ok bool) {
	switch code {
	case exitcode.CLIUsage:
		return store.FailureStagePrepare, store.FailureCategoryContract, true
	case exitcode.ConfigError, exitcode.PluginNotFound:
		return store.FailureStageTemplate, store.FailureCategoryContract, true
	case exitcode.SecretError:
		return store.FailureStagePrepare, store.FailureCategoryAuth, true
	case exitcode.AuthFailed:
		return store.FailureStageExecution, store.FailureCategoryAuth, true
	case exitcode.NetworkError:
		return store.FailureStageExecution, store.FailureCategoryNetwork, true
	case exitcode.Timeout:
		return store.FailureStageExecution, store.FailureCategoryTimeout, true
	case exitcode.SourceSchemaError:
		return store.FailureStageSourceSchema, store.FailureCategorySchema, true
	case exitcode.TargetSchemaError:
		return store.FailureStageTargetSchema, store.FailureCategorySchema, true
	case exitcode.PartitionError:
		return store.FailureStagePartition, store.FailureCategoryRuntime, true
	case exitcode.ExecutionError, exitcode.SystemResource, exitcode.ExternalProcError,
		exitcode.InterruptedSIGINT, exitcode.InterruptedSIGTERM:
		return store.FailureStageExecution, store.FailureCategoryRuntime, true
	case exitcode.DataError:
		return store.FailureStageExecution, store.FailureCategoryData, true
	case exitcode.CheckpointError:
		return store.FailureStageRecovery, store.FailureCategoryRuntime, true
	default:
		return "", "", false
	}
}

func inferFailureStage(errMsg, logTail string) string {
	s := strings.ToLower(errMsg + "\n" + logTail)
	switch {
	case strings.Contains(s, "contract") || strings.Contains(s, "external schema"):
		return store.FailureStageTargetSchema
	case strings.Contains(s, "ddl") || strings.Contains(s, "create table") || strings.Contains(s, "alter table"):
		return store.FailureStageTargetSchema
	case strings.Contains(s, "partition"):
		return store.FailureStagePartition
	case strings.Contains(s, "describe table") || strings.Contains(s, "introspect") || strings.Contains(s, "source schema"):
		return store.FailureStageSourceSchema
	case strings.Contains(s, "render") || strings.Contains(s, "template") || strings.Contains(s, "invalid job"):
		return store.FailureStageTemplate
	case strings.Contains(s, "no connected workers") || strings.Contains(s, "max concurrency") || strings.Contains(s, "full capacity"):
		return store.FailureStageQueue
	case strings.Contains(s, "dispatch"):
		return store.FailureStagePrepare
	default:
		return store.FailureStageExecution
	}
}

func inferFailureCategory(summary, logTail string) string {
	s := strings.ToLower(summary + "\n" + logTail)
	switch {
	case strings.Contains(s, "access denied") || strings.Contains(s, "authentication") ||
		strings.Contains(s, "unauthorized") || strings.Contains(s, "password") ||
		strings.Contains(s, "kerberos") || strings.Contains(s, "permission denied"):
		return store.FailureCategoryAuth
	case strings.Contains(s, "timeout") || strings.Contains(s, "deadline exceeded") || strings.Contains(s, "timed out"):
		return store.FailureCategoryTimeout
	case strings.Contains(s, "connection refused") || strings.Contains(s, "no route to host") ||
		strings.Contains(s, "broken pipe") || strings.Contains(s, "connection reset") ||
		strings.Contains(s, "dial tcp") || strings.Contains(s, "network"):
		return store.FailureCategoryNetwork
	case strings.Contains(s, "contract") || strings.Contains(s, "incompatible") || strings.Contains(s, "external mode"):
		return store.FailureCategoryContract
	case strings.Contains(s, "unknown column") || strings.Contains(s, "does not exist") ||
		strings.Contains(s, "no such table") || strings.Contains(s, "no such column") ||
		strings.Contains(s, "schema") || strings.Contains(s, "ddl"):
		return store.FailureCategorySchema
	case strings.Contains(s, "dirty") || strings.Contains(s, "parse") ||
		strings.Contains(s, "invalid input syntax") || strings.Contains(s, "overflow") ||
		strings.Contains(s, "truncat") || strings.Contains(s, "duplicate key"):
		return store.FailureCategoryData
	case strings.TrimSpace(summary) != "":
		return store.FailureCategoryRuntime
	default:
		return store.FailureCategoryUnknown
	}
}

func extractFailureSummary(errMsg, logTail string) string {
	s := strings.TrimSpace(errMsg)
	if s == "" {
		lines := strings.Split(strings.TrimSpace(logTail), "\n")
		for i := len(lines) - 1; i >= 0; i-- {
			line := strings.TrimSpace(lines[i])
			if line == "" {
				continue
			}
			lower := strings.ToLower(line)
			if strings.Contains(lower, "error") || strings.Contains(lower, "fail") || strings.Contains(lower, "exception") || strings.Contains(lower, "panic") {
				s = line
				break
			}
		}
		if s == "" && len(lines) > 0 {
			s = strings.TrimSpace(lines[len(lines)-1])
		}
	}
	if s == "" {
		return "execution failed without error message"
	}
	if idx := strings.IndexByte(s, '\n'); idx > 0 {
		s = strings.TrimSpace(s[:idx])
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

func normalizeForFingerprint(summary string) string {
	s := strings.ToLower(strings.TrimSpace(summary))
	s = reFailureTS.ReplaceAllString(s, "<ts>")
	s = reFailureUUID.ReplaceAllString(s, "<uuid>")
	s = reFailureHexID.ReplaceAllString(s, "<id>")
	s = reFailureIP.ReplaceAllString(s, "<ip>")
	s = reFailureNumber.ReplaceAllString(s, "<n>")
	s = reFailureSpaces.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}
