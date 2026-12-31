package spi

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
)

// TableBrief is a lightweight summary returned by Introspector.ListTables.
type TableBrief struct {
	Schema         string `json:"schema,omitempty"`
	Name           string `json:"name"`
	Type           string `json:"type,omitempty"` // e.g. "TABLE", "VIEW", "COLLECTION", "FILE", "DIR"
	Comment        string `json:"comment,omitempty"`
	ApproxRowCount *int64 `json:"approxRowCount,omitempty"`
}

// ColumnMetadata describes a single column discovered by Introspector.DescribeTable.
type ColumnMetadata struct {
	Name          string `json:"name"`
	RawType       string `json:"rawType"`
	CanonicalType string `json:"canonicalType"` // columnar.DataType.String()
	Nullable      bool   `json:"nullable"`
	PrimaryKey    bool   `json:"primaryKey,omitempty"`
	AutoIncrement bool   `json:"autoIncrement,omitempty"`
	DefaultValue  string `json:"defaultValue,omitempty"`
	Length        int64  `json:"length,omitempty"`
	Precision     int64  `json:"precision,omitempty"`
	Scale         int64  `json:"scale,omitempty"`
	Comment       string `json:"comment,omitempty"`
}

// TableMetadata is the full schema description returned by Introspector.DescribeTable.
type TableMetadata struct {
	Schema      string           `json:"schema,omitempty"`
	Name        string           `json:"name"`
	Type        string           `json:"type,omitempty"`
	Comment     string           `json:"comment,omitempty"`
	Columns     []ColumnMetadata `json:"columns"`
	PrimaryKeys []string         `json:"primaryKeys,omitempty"`
	Partitions  []ColumnMetadata `json:"partitions,omitempty"`
}

// Introspector provides control-plane metadata discovery reusing the plugin's
// native driver, authentication (TLS/Kerberos), and jdbc-bridge transport.
type Introspector interface {
	TestConnection(ctx context.Context, rawParam json.RawMessage) error
	ListSchemas(ctx context.Context, rawParam json.RawMessage) ([]string, error)
	ListTables(ctx context.Context, rawParam json.RawMessage, schema string) ([]TableBrief, error)
	DescribeTable(ctx context.Context, rawParam json.RawMessage, schema, table string) (*TableMetadata, error)
}

// DDLExecutor is an optional control-plane interface implemented by plugins
// capable of executing managed DDL statements (CREATE TABLE / ALTER TABLE)
// against a target endpoint using the plugin's native driver and auth.
type DDLExecutor interface {
	ExecuteDDL(ctx context.Context, rawParam json.RawMessage, statements []string) error
}

// MaxValueRequest describes a target-side MAX(column) lookup used to resolve
// incremental __max__<col> filter placeholders.
type MaxValueRequest struct {
	Schema          string `json:"schema,omitempty"`
	Table           string `json:"table"`
	Column          string `json:"column"`
	PartitionFilter string `json:"partitionFilter,omitempty"`
}

// MaxValueReader is an optional control-plane interface implemented by target
// plugins capable of returning the maximum value of a column in a target table
// (optionally scoped by a partition/snapshot predicate).
type MaxValueReader interface {
	GetMaxValue(ctx context.Context, rawParam json.RawMessage, req MaxValueRequest) (any, error)
}

// ParamSpec describes a single configuration parameter accepted by a plugin,
// used for dynamic UI form rendering and static validation.
type ParamSpec struct {
	Name        string `json:"name"`
	Type        string `json:"type"` // "string" | "int" | "bool" | "array" | "object"
	Required    bool   `json:"required,omitempty"`
	Default     any    `json:"default,omitempty"`
	Secret      bool   `json:"secret,omitempty"`
	Description string `json:"description,omitempty"`
}

// PluginDescriptor describes a plugin's identity, capabilities, and parameter schema.
type PluginDescriptor struct {
	Name         string      `json:"name"`
	Kind         string      `json:"kind"`                   // "reader" | "writer"
	Family       string      `json:"family"`                 // "rdbms" | "olap" | "nosql" | "hdfs" | "file" | "bridge" | "other"
	Capabilities []string    `json:"capabilities,omitempty"` // e.g. "introspect", "split_pk", "ddl"
	Params       []ParamSpec `json:"params,omitempty"`
}

var (
	introspectors = map[string]Introspector{}
	descriptors   = map[string]PluginDescriptor{}
)

// RegisterIntrospector registers a control-plane Introspector under one or more plugin names.
func RegisterIntrospector(i Introspector, names ...string) {
	if i == nil {
		return
	}
	regMu.Lock()
	defer regMu.Unlock()
	for _, name := range names {
		key := strings.ToLower(strings.TrimSpace(name))
		if key != "" {
			introspectors[key] = i
		}
	}
}

// GetIntrospector looks up a registered Introspector by plugin name (case-insensitive).
func GetIntrospector(name string) (Introspector, bool) {
	regMu.RLock()
	defer regMu.RUnlock()
	i, ok := introspectors[strings.ToLower(strings.TrimSpace(name))]
	return i, ok
}

// ListIntrospectors returns all plugin names that have a registered Introspector in sorted order.
func ListIntrospectors() []string {
	regMu.RLock()
	defer regMu.RUnlock()
	names := make([]string, 0, len(introspectors))
	for name := range introspectors {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// RegisterDescriptor registers self-describing metadata for a plugin.
func RegisterDescriptor(desc PluginDescriptor) {
	key := strings.ToLower(strings.TrimSpace(desc.Name))
	if key == "" {
		return
	}
	desc.Name = key
	regMu.Lock()
	defer regMu.Unlock()
	descriptors[key] = desc
}

// GetDescriptor returns the registered PluginDescriptor for name, or synthesizes
// a minimal fallback descriptor if the plugin is registered as a reader or writer.
func GetDescriptor(name string) (PluginDescriptor, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	regMu.RLock()
	defer regMu.RUnlock()
	if desc, ok := descriptors[key]; ok {
		return copyDescriptor(desc), true
	}
	if _, ok := readers[key]; ok {
		return synthesizeDescriptor(key, "reader"), true
	}
	if _, ok := writers[key]; ok {
		return synthesizeDescriptor(key, "writer"), true
	}
	return PluginDescriptor{}, false
}

// ListDescriptors returns descriptors for all registered plugins (explicitly
// described plugins plus synthesized fallbacks for remaining readers/writers),
// sorted by plugin name.
func ListDescriptors() []PluginDescriptor {
	regMu.RLock()
	defer regMu.RUnlock()

	seen := make(map[string]PluginDescriptor, len(readers)+len(writers)+len(descriptors))
	for name := range readers {
		seen[name] = synthesizeDescriptor(name, "reader")
	}
	for name := range writers {
		seen[name] = synthesizeDescriptor(name, "writer")
	}
	for name, desc := range descriptors {
		seen[name] = copyDescriptor(desc)
	}

	out := make([]PluginDescriptor, 0, len(seen))
	for _, desc := range seen {
		out = append(out, desc)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func synthesizeDescriptor(name, kind string) PluginDescriptor {
	desc := PluginDescriptor{
		Name:   name,
		Kind:   kind,
		Family: "other",
	}
	if _, ok := introspectors[name]; ok {
		desc.Capabilities = []string{"introspect"}
	}
	return desc
}

func copyDescriptor(d PluginDescriptor) PluginDescriptor {
	out := d
	if len(d.Capabilities) > 0 {
		out.Capabilities = append([]string(nil), d.Capabilities...)
	}
	if len(d.Params) > 0 {
		out.Params = append([]ParamSpec(nil), d.Params...)
	}
	return out
}
