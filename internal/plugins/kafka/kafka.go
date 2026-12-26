package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/wgzhao/addax/internal/columnar"
	"github.com/wgzhao/addax/internal/spi"
)

func init() {
	spi.RegisterReader("kafkareader", func() spi.Reader {
		return &Reader{}
	})
	spi.RegisterWriter("kafkawriter", func() spi.Writer {
		return &Writer{}
	})
}

func parseBrokers(brokerList string) ([]string, error) {
	var brokers []string
	for _, b := range strings.Split(brokerList, ",") {
		b = strings.TrimSpace(b)
		if b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return nil, fmt.Errorf("brokerList is required")
	}
	return brokers, nil
}

type readerParam struct {
	BrokerList      string            `json:"brokerList"`
	Topic           string            `json:"topic"`
	Column          []string          `json:"column"`
	MissingKeyValue *string           `json:"missingKeyValue"`
	Properties      map[string]string `json:"properties"`
}

type partitionSplit struct {
	Partition   int32 `json:"partition"`
	StartOffset int64 `json:"startOffset"`
	EndOffset   int64 `json:"endOffset"`
}

type Reader struct {
	brokers         []string
	topic           string
	columns         []string
	wildcard        bool
	missingKeyValue *string
	properties      map[string]string
	schema          *columnar.Schema
	client          *kgo.Client
}

func (r *Reader) Init(raw json.RawMessage) error {
	var p readerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse kafkareader parameter: %w", err)
	}
	brokers, err := parseBrokers(p.BrokerList)
	if err != nil {
		return fmt.Errorf("kafkareader: %w", err)
	}
	if strings.TrimSpace(p.Topic) == "" {
		return fmt.Errorf("kafkareader: topic is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("kafkareader: column is required")
	}

	wildcard := len(p.Column) == 1 && strings.TrimSpace(p.Column[0]) == "*"
	var fields []columnar.Field
	var cols []string
	if wildcard {
		fields = []columnar.Field{{Name: "value", Type: columnar.TypeString}}
	} else {
		for i, c := range p.Column {
			name := strings.TrimSpace(c)
			if name == "" {
				return fmt.Errorf("kafkareader: column[%d] is empty", i)
			}
			cols = append(cols, name)
			fields = append(fields, columnar.Field{Name: name, Type: columnar.TypeString})
		}
	}

	r.brokers = brokers
	r.topic = strings.TrimSpace(p.Topic)
	r.columns = cols
	r.wildcard = wildcard
	r.missingKeyValue = p.MissingKeyValue
	r.properties = p.Properties
	r.schema = &columnar.Schema{Fields: fields}
	return nil
}

func (r *Reader) Schema() *columnar.Schema {
	return r.schema
}

// Plan inspects start and end offsets for every partition of the topic and
// creates one bounded split per partition with unread messages.
func (r *Reader) Plan(_ int) ([]spi.Split, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := kgo.NewClient(kgo.SeedBrokers(r.brokers...))
	if err != nil {
		return nil, fmt.Errorf("kafkareader: create client: %w", err)
	}
	r.client = client

	adm := kadm.NewClient(client)
	starts, err := adm.ListStartOffsets(ctx, r.topic)
	if err != nil {
		return nil, fmt.Errorf("kafkareader: list start offsets for %q: %w", r.topic, err)
	}
	ends, err := adm.ListEndOffsets(ctx, r.topic)
	if err != nil {
		return nil, fmt.Errorf("kafkareader: list end offsets for %q: %w", r.topic, err)
	}

	topicStarts := starts[r.topic]
	topicEnds := ends[r.topic]
	parts := make([]int32, 0, len(topicEnds))
	for p := range topicEnds {
		parts = append(parts, p)
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })

	var splits []spi.Split
	for _, p := range parts {
		endOff := topicEnds[p]
		if endOff.Err != nil {
			return nil, fmt.Errorf("kafkareader: end offset partition %d: %w", p, endOff.Err)
		}
		startOff := topicStarts[p]
		if startOff.Err != nil {
			return nil, fmt.Errorf("kafkareader: start offset partition %d: %w", p, startOff.Err)
		}
		if endOff.Offset <= startOff.Offset {
			continue
		}
		payload, _ := json.Marshal(partitionSplit{
			Partition:   p,
			StartOffset: startOff.Offset,
			EndOffset:   endOff.Offset,
		})
		splits = append(splits, spi.Split{
			ID:      fmt.Sprintf("kafka-p%d-%d-%d", p, startOff.Offset, endOff.Offset),
			Payload: payload,
		})
	}
	return splits, nil
}

func (r *Reader) ReadSplit(
	ctx context.Context,
	sp spi.Split,
	pool *columnar.BoundedPool,
	sink spi.BatchSink,
) error {
	var pl partitionSplit
	if err := json.Unmarshal(sp.Payload, &pl); err != nil {
		return fmt.Errorf("kafkareader: decode split: %w", err)
	}
	if pl.EndOffset <= pl.StartOffset {
		return nil
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(r.brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			r.topic: {
				pl.Partition: kgo.NewOffset().At(pl.StartOffset),
			},
		}),
	)
	if err != nil {
		return fmt.Errorf("kafkareader: create partition consumer: %w", err)
	}
	defer client.Close()

	batch, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	batch.SplitID = sp.ID
	maxRows := pool.BatchSize()
	defer func() {
		if batch != nil {
			pool.Release(batch)
		}
	}()

	for {
		fetches := client.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			return fmt.Errorf("kafkareader: fetch partition %d: %w", pl.Partition, errs[0].Err)
		}
		done := false
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			if rec.Offset >= pl.EndOffset {
				done = true
				break
			}
			vals, err := r.decodeRecord(rec.Value)
			if err != nil {
				return fmt.Errorf("kafkareader: partition %d offset %d: %w", pl.Partition, rec.Offset, err)
			}
			for colIdx, v := range vals {
				if v == nil {
					batch.Columns[colIdx].AppendNull()
				} else {
					batch.Columns[colIdx].AppendString(*v)
				}
			}
			batch.NumRows++
			if batch.NumRows >= maxRows {
				batch.RecomputeBytes()
				if err := sink.Send(ctx, batch); err != nil {
					return err
				}
				batch, err = pool.Acquire(ctx)
				if err != nil {
					return err
				}
				batch.SplitID = sp.ID
			}
			if rec.Offset+1 >= pl.EndOffset {
				done = true
				break
			}
		}
		if done {
			break
		}
	}

	if batch != nil && batch.NumRows > 0 {
		batch.RecomputeBytes()
		if err := sink.Send(ctx, batch); err != nil {
			return err
		}
		batch = nil
	}
	return nil
}

func (r *Reader) decodeRecord(raw []byte) ([]*string, error) {
	if r.wildcard {
		s := string(raw)
		return []*string{&s}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("decode JSON message: %w", err)
	}
	out := make([]*string, len(r.columns))
	for i, col := range r.columns {
		v, ok := obj[col]
		if !ok {
			if r.missingKeyValue == nil {
				return nil, fmt.Errorf("missing key %q in message and missingKeyValue is not configured", col)
			}
			s := *r.missingKeyValue
			out[i] = &s
			continue
		}
		if v == nil {
			out[i] = nil
			continue
		}
		s := formatJSONValue(v)
		out[i] = &s
	}
	return out, nil
}

func formatJSONValue(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case json.Number:
		return val.String()
	case bool:
		return strconv.FormatBool(val)
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return fmt.Sprintf("%v", val)
		}
		return string(b)
	}
}

func (r *Reader) Close() error {
	if r.client != nil {
		r.client.Close()
	}
	return nil
}

type writerParam struct {
	BrokerList string            `json:"brokerList"`
	Topic      string            `json:"topic"`
	BatchSize  int               `json:"batchSize"`
	Column     []string          `json:"column"`
	Properties map[string]string `json:"properties"`
}

type Writer struct {
	brokers    []string
	topic      string
	batchSize  int
	columns    []string
	properties map[string]string
	client     *kgo.Client
}

func (w *Writer) Init(raw json.RawMessage, _ string) error {
	var p writerParam
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse kafkawriter parameter: %w", err)
	}
	brokers, err := parseBrokers(p.BrokerList)
	if err != nil {
		return fmt.Errorf("kafkawriter: %w", err)
	}
	if strings.TrimSpace(p.Topic) == "" {
		return fmt.Errorf("kafkawriter: topic is required")
	}
	if len(p.Column) == 0 {
		return fmt.Errorf("kafkawriter: column is required")
	}
	cols := make([]string, 0, len(p.Column))
	for i, c := range p.Column {
		name := strings.TrimSpace(c)
		if name == "" || name == "*" {
			return fmt.Errorf("kafkawriter: column[%d] %q is invalid ('*' is not allowed)", i, c)
		}
		cols = append(cols, name)
	}

	batchSize := p.BatchSize
	if batchSize <= 0 {
		batchSize = 1024
	}

	w.brokers = brokers
	w.topic = strings.TrimSpace(p.Topic)
	w.batchSize = batchSize
	w.columns = cols
	w.properties = p.Properties
	return nil
}

func (w *Writer) Prepare(_ context.Context, schema *columnar.Schema) error {
	if schema != nil && len(schema.Fields) != len(w.columns) {
		return fmt.Errorf("kafkawriter: schema has %d columns, writer configured %d",
			len(schema.Fields), len(w.columns))
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(w.brokers...),
		kgo.DefaultProduceTopic(w.topic),
	)
	if err != nil {
		return fmt.Errorf("kafkawriter: create producer: %w", err)
	}
	w.client = client
	return nil
}

func (w *Writer) OpenSplit(_ context.Context, _ string) (spi.SplitWriter, error) {
	return &kafkaSplitWriter{parent: w}, nil
}

func (w *Writer) CommitJob(_ context.Context, _ []string) error {
	return nil
}

func (w *Writer) Close() error {
	if w.client != nil {
		w.client.Close()
	}
	return nil
}

type kafkaSplitWriter struct {
	parent  *Writer
	pending []*kgo.Record
}

func (s *kafkaSplitWriter) WriteBatch(ctx context.Context, batch *columnar.Batch) error {
	if len(batch.Columns) != len(s.parent.columns) {
		return fmt.Errorf("kafkawriter: batch has %d columns, expected %d",
			len(batch.Columns), len(s.parent.columns))
	}
	for row := range batch.NumRows {
		payload, err := encodeRowJSON(batch, row, s.parent.columns)
		if err != nil {
			return fmt.Errorf("kafkawriter: encode row %d: %w", row, err)
		}
		s.pending = append(s.pending, &kgo.Record{
			Topic: s.parent.topic,
			Value: payload,
		})
		if len(s.pending) >= s.parent.batchSize {
			if err := s.flush(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *kafkaSplitWriter) Commit(ctx context.Context) error {
	return s.flush(ctx)
}

func (s *kafkaSplitWriter) Abort(_ context.Context) error {
	s.pending = nil
	return nil
}

func (s *kafkaSplitWriter) flush(ctx context.Context) error {
	if len(s.pending) == 0 {
		return nil
	}
	recs := s.pending
	s.pending = nil
	if err := s.parent.client.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		return fmt.Errorf("kafkawriter: produce %d records: %w", len(recs), err)
	}
	return nil
}

func encodeRowJSON(batch *columnar.Batch, row int, colNames []string) ([]byte, error) {
	obj := make(map[string]any, len(colNames))
	for i, name := range colNames {
		cv := &batch.Columns[i]
		if cv.IsNull(row) {
			obj[name] = nil
			continue
		}
		switch cv.Type {
		case columnar.TypeLong:
			obj[name] = cv.Int64s[row]
		case columnar.TypeDouble:
			obj[name] = cv.Float64s[row]
		case columnar.TypeBool:
			obj[name] = cv.Bools[row]
		case columnar.TypeDate:
			obj[name] = time.UnixMicro(cv.Int64s[row]).UTC().Format("2006-01-02")
		case columnar.TypeTimestamp, columnar.TypeTimestampTZ:
			t := time.UnixMicro(cv.Int64s[row]).UTC()
			if t.Nanosecond() == 0 {
				obj[name] = t.Format("2006-01-02 15:04:05")
			} else {
				obj[name] = t.Format("2006-01-02 15:04:05.999999")
			}
		case columnar.TypeBytes:
			obj[name] = string(cv.BytesAt(row))
		default:
			obj[name] = string(cv.BytesAt(row))
		}
	}
	return json.Marshal(obj)
}
