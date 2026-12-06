package metrics

import (
	"fmt"
	"time"
)

// Columnar are the numbers of the metrics osmia_columnar_*, and of the
// metrics of the size of the Append-Only tables.
type Columnar struct {
	// WriteBufferBytes is the memory of the MemParts of the node, and
	// WriteStall the time for which the appends waited for room or for a
	// merge.
	WriteBufferBytes int64
	WriteStall       time.Duration
	// Parts is the number of the live parts, and MaxPartsPerPartition the
	// most unmerged parts of one partition.
	Parts                int
	MaxPartsPerPartition int
	// StepBytes are the bytes that the steps wrote, by the kinds of the
	// steps, in the order of the kinds.
	StepBytes []StepBytes
	// DeletedDataParts is the number of the parts that hold deleted data
	// and wait for their rewrite, and DeletedDataOldestAge the age of the
	// oldest such deletion, or 0 when there is none.
	DeletedDataParts     int
	DeletedDataOldestAge time.Duration
	// ExpiredParts is the number of the parts that TTL deleted.
	ExpiredParts uint64
	// Tables holds the size of each Append-Only table.
	Tables []TableSize
}

// TableSize is the size of one table: its rows, the bytes of its parts, and
// its names.
type TableSize struct {
	Schema, Table string
	Rows          uint64
	PartBytes     int64
}

// ObserveColumnar makes the metrics osmia_columnar_* and the metrics of the
// size of the Append-Only tables return the numbers that read returns, at
// each scrape. The server calls it after it opened the storage. Before
// that, each metric without a label is 0, and each metric with a label has
// no series. When read fails, /metrics answers 500.
func (r *Registry) ObserveColumnar(read func() (Columnar, error)) { r.columnar.Store(&read) }

// readColumnar returns the numbers of the Columnar Store, and true when it
// read them.
func (r *Registry) readColumnar() (Columnar, bool, error) {
	read := r.columnar.Load()
	if read == nil {
		return Columnar{}, false, nil
	}
	c, err := (*read)()
	return c, err == nil, err
}

// registerColumnar registers the metrics osmia_columnar_*, osmia_table_rows,
// and osmia_table_size_bytes.
func (r *Registry) registerColumnar() error {
	values := []struct {
		name     string
		register func(func() (float64, error)) error
		get      func(Columnar) float64
	}{
		{"osmia_columnar_write_buffer_bytes", r.reg.RegisterOsmiaColumnarWriteBufferBytesFunc, func(c Columnar) float64 { return float64(c.WriteBufferBytes) }},
		{"osmia_columnar_write_stall_seconds_total", r.reg.RegisterOsmiaColumnarWriteStallSecondsTotalFunc, func(c Columnar) float64 { return c.WriteStall.Seconds() }},
		{"osmia_columnar_parts", r.reg.RegisterOsmiaColumnarPartsFunc, func(c Columnar) float64 { return float64(c.Parts) }},
		{"osmia_columnar_max_parts_per_partition", r.reg.RegisterOsmiaColumnarMaxPartsPerPartitionFunc, func(c Columnar) float64 { return float64(c.MaxPartsPerPartition) }},
		{"osmia_columnar_deleted_data_parts", r.reg.RegisterOsmiaColumnarDeletedDataPartsFunc, func(c Columnar) float64 { return float64(c.DeletedDataParts) }},
		{"osmia_columnar_deleted_data_oldest_age_seconds", r.reg.RegisterOsmiaColumnarDeletedDataOldestAgeSecondsFunc, func(c Columnar) float64 { return c.DeletedDataOldestAge.Seconds() }},
		{"osmia_columnar_expired_parts_total", r.reg.RegisterOsmiaColumnarExpiredPartsTotalFunc, func(c Columnar) float64 { return float64(c.ExpiredParts) }},
	}
	for _, v := range values {
		get := v.get
		err := v.register(func() (float64, error) {
			c, _, err := r.readColumnar()
			if err != nil {
				return 0, err
			}
			return get(c), nil
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", v.name, err)
		}
	}
	err := r.reg.RegisterOsmiaColumnarStepBytesTotalFunc(func(add func(kind string, n float64)) error {
		c, _, err := r.readColumnar()
		for _, b := range c.StepBytes {
			add(b.Kind, float64(b.Bytes))
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("register osmia_columnar_step_bytes_total: %w", err)
	}
	tables := []struct {
		name     string
		register func(func(add func(schemaName, tableName string, n float64)) error) error
		get      func(TableSize) float64
	}{
		{"osmia_columnar_size_bytes", r.reg.RegisterOsmiaColumnarSizeBytesFunc, func(t TableSize) float64 { return float64(t.PartBytes) }},
		{"osmia_table_rows", r.reg.RegisterOsmiaTableRowsFunc, func(t TableSize) float64 { return float64(t.Rows) }},
		{"osmia_table_size_bytes", r.reg.RegisterOsmiaTableSizeBytesFunc, func(t TableSize) float64 { return float64(t.PartBytes) }},
	}
	for _, v := range tables {
		get := v.get
		err := v.register(func(add func(schemaName, tableName string, n float64)) error {
			c, _, err := r.readColumnar()
			for _, t := range c.Tables {
				add(t.Schema, t.Table, get(t))
			}
			return err
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", v.name, err)
		}
	}
	return nil
}
