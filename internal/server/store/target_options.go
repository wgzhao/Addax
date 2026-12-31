package store

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Target option section keys inside Collection.TargetOptions.
const (
	TargetOptionHDFS  = "hdfs"
	TargetOptionRDBMS = "rdbms"
	TargetOptionDoris = "doris"
)

// HDFS partition creation modes.
const (
	PartitionCreationPlatform = "PLATFORM"
	PartitionCreationExternal = "EXTERNAL"
)

// Doris table modeling constants aligned with addax-admin DorisTableOptions.
const (
	DorisKeyModelAuto      = "AUTO"
	DorisKeyModelUnique    = "UNIQUE"
	DorisKeyModelDuplicate = "DUPLICATE"
	DorisKeyModelAggregate = "AGGREGATE"

	DorisDistHash   = "HASH"
	DorisDistRandom = "RANDOM"

	DorisPartitionNone    = "NONE"
	DorisPartitionDynamic = "DYNAMIC"

	DorisDefaultPartitionStart  = -30
	DorisDefaultPartitionEnd    = 3
	DorisDefaultPartitionPrefix = "p"
	DorisDefaultRandomBuckets   = 10
)

var dorisPartitionPrefixRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// HDFSTableOptions holds typed HDFS/Hive table-level options from target_options.hdfs.
type HDFSTableOptions struct {
	StorageFormat         string
	CompressFormat        string
	PartitionCreationMode string
}

// RDBMSTableOptions holds typed RDBMS table-level options from target_options.rdbms.
type RDBMSTableOptions struct {
	BusinessDateColumn string
	CreatePrimaryKey   bool
}

// DorisTableOptions holds typed Doris table-level options from target_options.doris.
type DorisTableOptions struct {
	KeyModel            string
	KeyColumns          []string
	DistributionType    string
	DistributionColumns []string
	Buckets             string
	ReplicationNum      *int
	PartitionMode       string
	PartitionColumn     string
	PartitionStart      int
	PartitionEnd        int
	PartitionPrefix     string
}

// ParseHDFSTableOptions reads target_options.hdfs (also accepting legacy top-level
// storageFormat/compressFormat/partitionCreationMode when section keys are absent).
func ParseHDFSTableOptions(raw json.RawMessage) (HDFSTableOptions, error) {
	opts := HDFSTableOptions{
		PartitionCreationMode: PartitionCreationPlatform,
	}
	root := parseJSONObject(raw)
	if root == nil {
		return opts, nil
	}
	sec := objectSection(root, TargetOptionHDFS)

	if sf := firstString(sec, root, "storageFormat"); sf != "" {
		opts.StorageFormat = strings.ToLower(sf)
	}
	if cf := firstString(sec, root, "compressFormat"); cf != "" {
		opts.CompressFormat = strings.ToLower(cf)
	}
	if mode := firstString(sec, root, "partitionCreationMode"); mode != "" {
		upper := strings.ToUpper(mode)
		if upper != PartitionCreationPlatform && upper != PartitionCreationExternal {
			return opts, fmt.Errorf("hdfs.partitionCreationMode must be PLATFORM or EXTERNAL, got %q", mode)
		}
		opts.PartitionCreationMode = upper
	}
	return opts, nil
}

// ParseRDBMSTableOptions reads target_options.rdbms. createPrimaryKey defaults to
// true so absent configuration preserves existing primary-key creation behavior.
func ParseRDBMSTableOptions(raw json.RawMessage) RDBMSTableOptions {
	opts := RDBMSTableOptions{
		CreatePrimaryKey: true,
	}
	root := parseJSONObject(raw)
	if root == nil {
		return opts
	}
	sec := objectSection(root, TargetOptionRDBMS)
	if sec == nil {
		return opts
	}
	if col, ok := sec["businessDateColumn"].(string); ok {
		opts.BusinessDateColumn = strings.TrimSpace(col)
	}
	if cpk, ok := sec["createPrimaryKey"].(bool); ok {
		opts.CreatePrimaryKey = cpk
	}
	return opts
}

// ParseDorisTableOptions parses and validates target_options.doris using the
// same rules as addax-admin's DorisTableOptions (ADR-0015 Phase 2).
func ParseDorisTableOptions(raw json.RawMessage) (DorisTableOptions, error) {
	opts := DorisTableOptions{
		KeyModel:         DorisKeyModelAuto,
		DistributionType: DorisDistHash,
		Buckets:          "AUTO",
		PartitionMode:    DorisPartitionNone,
		PartitionStart:   DorisDefaultPartitionStart,
		PartitionEnd:     DorisDefaultPartitionEnd,
		PartitionPrefix:  DorisDefaultPartitionPrefix,
	}
	root := parseJSONObject(raw)
	if root == nil {
		return opts, nil
	}
	sec := objectSection(root, TargetOptionDoris)
	if sec == nil {
		return opts, nil
	}

	if km := stringField(sec, "keyModel"); km != "" {
		upper := strings.ToUpper(km)
		switch upper {
		case DorisKeyModelAuto, DorisKeyModelUnique, DorisKeyModelDuplicate, DorisKeyModelAggregate:
			opts.KeyModel = upper
		default:
			return opts, fmt.Errorf("doris.keyModel must be AUTO, UNIQUE, DUPLICATE, or AGGREGATE, got %q", km)
		}
	}

	keyCols, err := stringSliceField(sec, "keyColumns")
	if err != nil {
		return opts, err
	}
	opts.KeyColumns = keyCols

	if dt := stringField(sec, "distributionType"); dt != "" {
		upper := strings.ToUpper(dt)
		if upper != DorisDistHash && upper != DorisDistRandom {
			return opts, fmt.Errorf("doris.distributionType must be HASH or RANDOM, got %q", dt)
		}
		opts.DistributionType = upper
	}

	distCols, err := stringSliceField(sec, "distributionColumns")
	if err != nil {
		return opts, err
	}
	opts.DistributionColumns = distCols

	if bRaw, ok := sec["buckets"]; ok && bRaw != nil {
		bStr := strings.TrimSpace(fmt.Sprint(bRaw))
		if bStr != "" {
			upper := strings.ToUpper(bStr)
			if upper == "AUTO" {
				opts.Buckets = "AUTO"
			} else {
				n, err := strconv.Atoi(upper)
				if err != nil || n < 1 || n > 1024 {
					return opts, fmt.Errorf("doris.buckets must be AUTO or an integer in 1..1024, got %q", bStr)
				}
				opts.Buckets = strconv.Itoa(n)
			}
		}
	}

	if rnRaw, ok := sec["replicationNum"]; ok && rnRaw != nil {
		rnStr := strings.TrimSpace(fmt.Sprint(rnRaw))
		if rnStr != "" {
			n, err := strconv.Atoi(rnStr)
			if err != nil || n < 1 || n > 10 {
				return opts, fmt.Errorf("doris.replicationNum must be an integer in 1..10, got %q", rnStr)
			}
			opts.ReplicationNum = &n
		}
	}

	if pm := stringField(sec, "partitionMode"); pm != "" {
		upper := strings.ToUpper(pm)
		if upper != DorisPartitionNone && upper != DorisPartitionDynamic {
			return opts, fmt.Errorf("doris.partitionMode must be NONE or DYNAMIC, got %q", pm)
		}
		opts.PartitionMode = upper
	}

	opts.PartitionColumn = stringField(sec, "partitionColumn")
	if v, ok, err := intField(sec, "partitionStart"); err != nil {
		return opts, fmt.Errorf("doris.partitionStart must be an integer: %w", err)
	} else if ok {
		opts.PartitionStart = v
	}
	if v, ok, err := intField(sec, "partitionEnd"); err != nil {
		return opts, fmt.Errorf("doris.partitionEnd must be an integer: %w", err)
	} else if ok {
		opts.PartitionEnd = v
	}
	if prefix := stringField(sec, "partitionPrefix"); prefix != "" {
		opts.PartitionPrefix = prefix
	}

	if opts.PartitionMode == DorisPartitionDynamic {
		if opts.PartitionColumn == "" {
			return opts, fmt.Errorf("doris.partitionColumn is required when partitionMode is DYNAMIC")
		}
		if opts.PartitionStart > -1 {
			return opts, fmt.Errorf("doris.partitionStart must be negative for DYNAMIC partition, got %d", opts.PartitionStart)
		}
		if opts.PartitionEnd < 0 {
			return opts, fmt.Errorf("doris.partitionEnd must be >= 0 for DYNAMIC partition, got %d", opts.PartitionEnd)
		}
		if opts.PartitionEnd-opts.PartitionStart > 1000 {
			return opts, fmt.Errorf("doris dynamic partition window %d..%d is too large (max 1000)", opts.PartitionStart, opts.PartitionEnd)
		}
		if opts.Buckets == "AUTO" {
			return opts, fmt.Errorf("doris dynamic partition requires an explicit bucket count, not AUTO")
		}
		if !dorisPartitionPrefixRE.MatchString(opts.PartitionPrefix) {
			return opts, fmt.Errorf("doris.partitionPrefix %q must match ^[A-Za-z_][A-Za-z0-9_]*$", opts.PartitionPrefix)
		}
	}

	return opts, nil
}

func parseJSONObject(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil
	}
	return m
}

func objectSection(root map[string]any, key string) map[string]any {
	if root == nil {
		return nil
	}
	sec, ok := root[key].(map[string]any)
	if !ok {
		return nil
	}
	return sec
}

func firstString(primary, fallback map[string]any, key string) string {
	if s := stringField(primary, key); s != "" {
		return s
	}
	return stringField(fallback, key)
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(v)
}

func intField(m map[string]any, key string) (int, bool, error) {
	if m == nil {
		return 0, false, nil
	}
	raw, exists := m[key]
	if !exists || raw == nil {
		return 0, false, nil
	}
	switch v := raw.(type) {
	case float64:
		return int(v), true, nil
	case int:
		return v, true, nil
	case int64:
		return int(v), true, nil
	case json.Number:
		n, err := v.Int64()
		return int(n), true, err
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return 0, false, nil
		}
		n, err := strconv.Atoi(s)
		return n, true, err
	default:
		return 0, false, fmt.Errorf("unexpected type %T", raw)
	}
}

func stringSliceField(m map[string]any, key string) ([]string, error) {
	if m == nil {
		return nil, nil
	}
	raw, exists := m[key]
	if !exists || raw == nil {
		return nil, nil
	}
	var out []string
	addUnique := func(s string) {
		t := strings.TrimSpace(s)
		if t == "" {
			return
		}
		for _, prev := range out {
			if strings.EqualFold(prev, t) {
				return
			}
		}
		out = append(out, t)
	}
	switch v := raw.(type) {
	case []any:
		for _, elem := range v {
			if elem != nil {
				addUnique(fmt.Sprint(elem))
			}
		}
	case string:
		for _, part := range strings.Split(v, ",") {
			addUnique(part)
		}
	default:
		return nil, fmt.Errorf("doris.%s must be an array or comma-separated string", key)
	}
	return out, nil
}
