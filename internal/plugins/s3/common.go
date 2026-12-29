package s3plugin

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/wgzhao/addax/internal/columnar"
)

type s3ConnConfig struct {
	Endpoint               string
	Region                 string
	AccessID               string
	AccessKey              string
	SessionToken           string
	PathStyleAccessEnabled *bool
}

func newS3Client(_ context.Context, cfg s3ConnConfig) (*s3.Client, error) {
	region := firstNonEmpty(cfg.Region, os.Getenv("AWS_REGION"), os.Getenv("AWS_DEFAULT_REGION"), "us-east-1")

	var creds aws.CredentialsProvider = aws.AnonymousCredentials{}
	if cfg.AccessID != "" || cfg.AccessKey != "" {
		creds = credentials.NewStaticCredentialsProvider(cfg.AccessID, cfg.AccessKey, cfg.SessionToken)
	} else if envID, envKey := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"); envID != "" || envKey != "" {
		creds = credentials.NewStaticCredentialsProvider(envID, envKey, os.Getenv("AWS_SESSION_TOKEN"))
	}

	endpoint := strings.TrimSpace(cfg.Endpoint)
	usePathStyle := false
	if cfg.PathStyleAccessEnabled != nil {
		usePathStyle = *cfg.PathStyleAccessEnabled
	} else if endpoint != "" {
		usePathStyle = true
	}

	opts := s3.Options{
		Region:       region,
		Credentials:  creds,
		UsePathStyle: usePathStyle,
	}
	if endpoint != "" {
		opts.BaseEndpoint = aws.String(endpoint)
	}
	return s3.New(opts), nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func parseStringOrSlice(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		if strings.TrimSpace(s) == "" {
			return nil, nil
		}
		return []string{s}, nil
	}
	var list []string
	if err := json.Unmarshal(trimmed, &list); err != nil {
		return nil, err
	}
	return list, nil
}

func parseColumnType(t string) (columnar.DataType, error) {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "", "string", "varchar", "char", "text":
		return columnar.TypeString, nil
	case "long", "int", "integer", "bigint", "smallint", "tinyint", "int64":
		return columnar.TypeLong, nil
	case "double", "float", "float64", "decimal", "numeric":
		return columnar.TypeDouble, nil
	case "bool", "boolean":
		return columnar.TypeBool, nil
	case "date":
		return columnar.TypeDate, nil
	case "timestamp", "datetime":
		return columnar.TypeTimestamp, nil
	case "timestamptz":
		return columnar.TypeTimestampTZ, nil
	case "bytes", "binary":
		return columnar.TypeBytes, nil
	default:
		return columnar.ParseDataType(t)
	}
}

func appendParsedValue(cv *columnar.ColumnVector, raw, dateLayout, nullFormat string, hasNullFormat bool) error {
	if hasNullFormat && raw == nullFormat {
		cv.AppendNull()
		return nil
	}
	if !hasNullFormat && raw == "" && cv.Type != columnar.TypeString && cv.Type != columnar.TypeBytes {
		cv.AppendNull()
		return nil
	}
	switch cv.Type {
	case columnar.TypeString:
		cv.AppendString(raw)
	case columnar.TypeBytes:
		cv.AppendBytes([]byte(raw))
	case columnar.TypeLong:
		v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return err
		}
		cv.AppendInt64(v)
	case columnar.TypeDouble:
		v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil {
			return err
		}
		cv.AppendFloat64(v)
	case columnar.TypeBool:
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "true", "1", "t", "y", "yes":
			cv.AppendBool(true)
		case "false", "0", "f", "n", "no":
			cv.AppendBool(false)
		default:
			return fmt.Errorf("invalid bool %q", raw)
		}
	case columnar.TypeDate, columnar.TypeTimestamp, columnar.TypeTimestampTZ:
		us, err := parseTimeMicros(strings.TrimSpace(raw), dateLayout)
		if err != nil {
			return err
		}
		cv.AppendInt64(us)
	}
	return nil
}

func parseTimeMicros(s, layout string) (int64, error) {
	if layout != "" {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	for _, l := range []string{
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
		"2006/01/02 15:04:05",
		"2006/01/02",
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if t, err := time.ParseInLocation(l, s, time.UTC); err == nil {
			return t.UTC().UnixMicro(), nil
		}
	}
	return 0, fmt.Errorf("unsupported date/time value %q", s)
}

func javaDateFormatToGo(fmtStr string) string {
	switch strings.TrimSpace(fmtStr) {
	case "", "yyyy-MM-dd HH:mm:ss":
		return "2006-01-02 15:04:05"
	case "yyyy-MM-dd":
		return "2006-01-02"
	case "yyyy/MM/dd HH:mm:ss":
		return "2006/01/02 15:04:05"
	case "yyyy/MM/dd":
		return "2006/01/02"
	case "yyyyMMdd":
		return "20060102"
	default:
		r := strings.NewReplacer(
			"yyyy", "2006",
			"MM", "01",
			"dd", "02",
			"HH", "15",
			"mm", "04",
			"ss", "05",
			"SSS", "000",
		)
		return r.Replace(fmtStr)
	}
}

func rawJSONToString(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) >= 2 && trimmed[0] == '"' && trimmed[len(trimmed)-1] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err == nil {
			return s
		}
	}
	return string(trimmed)
}
