package offlinesink

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/PL290723/feature-store-distribuido/internal/model"
)

var tsType = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}

func encodeParquet(entityKey string, rows []model.FeatureVector) ([]byte, error) {
	nameSet := map[string]struct{}{}
	for _, r := range rows {
		for name := range r.Features {
			nameSet[name] = struct{}{}
		}
	}
	names := make([]string, 0, len(nameSet))
	for name := range nameSet {
		if name == entityKey || name == "event_timestamp" || name == "created_timestamp" {
			return nil, fmt.Errorf("el nombre de feature %q choca con una columna reservada", name)
		}
		names = append(names, name)
	}
	sort.Strings(names)

	fields := []arrow.Field{
		{Name: entityKey, Type: arrow.BinaryTypes.String},
		{Name: "event_timestamp", Type: tsType},
		{Name: "created_timestamp", Type: tsType},
	}
	for _, name := range names {
		fields = append(fields, arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Float64, Nullable: true})
	}
	schema := arrow.NewSchema(fields, nil)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	ids := b.Field(0).(*array.StringBuilder)
	eventTS := b.Field(1).(*array.TimestampBuilder)
	createdTS := b.Field(2).(*array.TimestampBuilder)
	for _, r := range rows {
		ids.Append(r.EntityID)
		eventTS.Append(arrow.Timestamp(r.EventTimestamp.UnixMicro()))
		createdTS.Append(arrow.Timestamp(r.CreatedTimestamp.UnixMicro()))
		for i, name := range names {
			fb := b.Field(3 + i).(*array.Float64Builder)
			if v, ok := r.Features[name]; ok {
				fb.Append(v)
			} else {
				fb.AppendNull()
			}
		}
	}
	rec := b.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	w, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	if err != nil {
		return nil, err
	}
	if err := w.Write(rec); err != nil {
		_ = w.Close()
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
