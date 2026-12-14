package metrics

import (
	"fmt"
	"sync/atomic"
	"time"
)

// Columnar are the numbers of the metrics osmia_columnar_*: the numbers of
// the Columnar Stores of the shards of the node.
type Columnar struct {
	// SizeBytes is the bytes of all the .cpart files, Parts the number of
	// the live files, and PinnedBytes the bytes of the files that only views
	// and steps keep.
	SizeBytes   int64
	Parts       int
	PinnedBytes int64
	// CacheBytes is the memory of the chunk cache.
	CacheBytes int64
	// SealBytes and RewriteBytes are the bytes of the files that the seals
	// and the rewrites wrote.
	SealBytes, RewriteBytes uint64
	// DeletedDataParts is the number of the files that hold rows that a
	// purge or a truncate deleted, and DeletedDataOldestAge the age of the
	// oldest such deletion, or 0 when there is none.
	DeletedDataParts     int
	DeletedDataOldestAge time.Duration
}

// columnarObserver holds the function that gives the numbers of the
// metrics osmia_columnar_*, nil until the server sets it.
type columnarObserver struct {
	read atomic.Pointer[func() (Columnar, error)]
}

// ObserveColumnar makes the metrics osmia_columnar_* return the numbers that
// read returns, at each scrape. Before that, each metric without a label is
// 0, and osmia_columnar_step_bytes_total has no series. When read fails,
// /metrics answers 500.
func (r *Registry) ObserveColumnar(read func() (Columnar, error)) { r.columnar.read.Store(&read) }

// readColumnar returns the numbers of the Columnar Stores, and true when it
// read them.
func (r *Registry) readColumnar() (Columnar, bool, error) {
	read := r.columnar.read.Load()
	if read == nil {
		return Columnar{}, false, nil
	}
	c, err := (*read)()
	return c, err == nil, err
}

// registerColumnar registers the metrics osmia_columnar_*.
func (r *Registry) registerColumnar() error {
	values := []struct {
		name     string
		register func(func() (float64, error)) error
		get      func(Columnar) float64
	}{
		{"osmia_columnar_size_bytes", r.reg.RegisterOsmiaColumnarSizeBytesFunc, func(c Columnar) float64 { return float64(c.SizeBytes) }},
		{"osmia_columnar_parts", r.reg.RegisterOsmiaColumnarPartsFunc, func(c Columnar) float64 { return float64(c.Parts) }},
		{"osmia_columnar_pinned_bytes", r.reg.RegisterOsmiaColumnarPinnedBytesFunc, func(c Columnar) float64 { return float64(c.PinnedBytes) }},
		{"osmia_columnar_cache_bytes", r.reg.RegisterOsmiaColumnarCacheBytesFunc, func(c Columnar) float64 { return float64(c.CacheBytes) }},
		{"osmia_columnar_deleted_data_parts", r.reg.RegisterOsmiaColumnarDeletedDataPartsFunc, func(c Columnar) float64 { return float64(c.DeletedDataParts) }},
		{"osmia_columnar_deleted_data_oldest_age_seconds", r.reg.RegisterOsmiaColumnarDeletedDataOldestAgeSecondsFunc, func(c Columnar) float64 { return c.DeletedDataOldestAge.Seconds() }},
	}
	for _, v := range values {
		get := v.get
		err := v.register(func() (float64, error) {
			c, _, err := r.readColumnar()
			return get(c), err
		})
		if err != nil {
			return fmt.Errorf("register %s: %w", v.name, err)
		}
	}
	err := r.reg.RegisterOsmiaColumnarStepBytesTotalFunc(func(add func(kind string, n float64)) error {
		c, ok, err := r.readColumnar()
		if ok {
			add("seal", float64(c.SealBytes))
			add("rewrite", float64(c.RewriteBytes))
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("register osmia_columnar_step_bytes_total: %w", err)
	}
	return nil
}
