package metrics

import (
	"fmt"
	"time"
)

// Storage are the numbers of the metrics osmia_storage_*: the numbers of the
// storage engine of the Table / State layer.
type Storage struct {
	// WriteBufferBytes is the memory of the active memtable and of the
	// memtable that waits for its flush, and WriteBufferRangeDeletions the
	// number of the range deletions of the active memtable.
	WriteBufferBytes          int64
	WriteBufferRangeDeletions int64
	// WriteStall is the time for which writes waited in front of the log for a
	// checkpoint or a memtable flush.
	WriteStall time.Duration
	// Level0Runs is the number of the runs of level 0.
	Level0Runs int
	// MergePendingBytes is the sum of the bytes by which each level from 1
	// to 5 is larger than its target.
	MergePendingBytes uint64
	// ExtraSlices is the number of the slices beyond one for each data file.
	ExtraSlices int64
	// ManifestBytes is the size of the manifest.
	ManifestBytes int
	// StepBytes are the bytes that the steps wrote, by the kinds of the
	// steps, in the order of the kinds.
	StepBytes []StepBytes
	// PinnedMemoryBytes is the memory of the memtables that only snapshots
	// keep, and PinnedDiskBytes the bytes of the files that only snapshots
	// and copies keep.
	PinnedMemoryBytes, PinnedDiskBytes int64
	// CacheBytes is the memory of the block cache, and OpenFiles the number
	// of the open files.
	CacheBytes int64
	OpenFiles  int
	// DeletedDataFiles is the number of the files that hold the data of a
	// range deletion and wait for their rewrite, and DeletedDataOldestAge
	// the age of the oldest such range deletion, or 0 when there is none.
	// UnverifiedOldestAge is the age since the oldest verification time of a
	// data or value file across all stores, or 0 when there is none.
	DeletedDataFiles     int
	DeletedDataOldestAge time.Duration
	UnverifiedOldestAge  time.Duration
	// ValueGarbageBytes is the bytes of the values of the value files that
	// no reference refers to, by the estimate of the manifest.
	ValueGarbageBytes uint64
	// DataFiles and ValueFiles are the numbers of the files of the state.
	DataFiles, ValueFiles int
}

// StepBytes are the bytes that the steps of one kind wrote. Kind is the value
// of the label kind.
type StepBytes struct {
	Kind  string
	Bytes uint64
}

// ObserveStorage makes the metrics osmia_storage_* return the numbers that
// read returns, at each scrape. The server calls it after it opened the
// storage. Before that, each metric without a label is 0, and each metric
// with the label kind has no series. When read fails, /metrics answers 500.
func (r *Registry) ObserveStorage(read func() (Storage, error)) { r.storage.Store(&read) }

// readStorage returns the numbers of the storage, and true when it read
// them. Before ObserveStorage, it returns the zero Storage and false.
func (r *Registry) readStorage() (Storage, bool, error) {
	read := r.storage.Load()
	if read == nil {
		return Storage{}, false, nil
	}
	s, err := (*read)()
	return s, err == nil, err
}

// storageValue returns the function of a metric without a label that reads
// the storage at each scrape, and gives the value that get takes from its
// numbers.
func (r *Registry) storageValue(get func(Storage) float64) func() (float64, error) {
	return func() (float64, error) {
		s, _, err := r.readStorage()
		if err != nil {
			return 0, err
		}
		return get(s), nil
	}
}

// registerStorage registers the metrics osmia_storage_*.
func (r *Registry) registerStorage() error {
	values := []struct {
		name     string
		register func(func() (float64, error)) error
		get      func(Storage) float64
	}{
		{"osmia_storage_write_buffer_bytes", r.reg.RegisterOsmiaStorageWriteBufferBytesFunc, func(s Storage) float64 { return float64(s.WriteBufferBytes) }},
		{"osmia_storage_write_stall_seconds_total", r.reg.RegisterOsmiaStorageWriteStallSecondsTotalFunc, func(s Storage) float64 { return s.WriteStall.Seconds() }},
		{"osmia_storage_write_buffer_range_deletions", r.reg.RegisterOsmiaStorageWriteBufferRangeDeletionsFunc, func(s Storage) float64 { return float64(s.WriteBufferRangeDeletions) }},
		{"osmia_storage_level0_runs", r.reg.RegisterOsmiaStorageLevel0RunsFunc, func(s Storage) float64 { return float64(s.Level0Runs) }},
		{"osmia_storage_merge_pending_bytes", r.reg.RegisterOsmiaStorageMergePendingBytesFunc, func(s Storage) float64 { return float64(s.MergePendingBytes) }},
		{"osmia_storage_extra_slices", r.reg.RegisterOsmiaStorageExtraSlicesFunc, func(s Storage) float64 { return float64(s.ExtraSlices) }},
		{"osmia_storage_manifest_bytes", r.reg.RegisterOsmiaStorageManifestBytesFunc, func(s Storage) float64 { return float64(s.ManifestBytes) }},
		{"osmia_storage_cache_bytes", r.reg.RegisterOsmiaStorageCacheBytesFunc, func(s Storage) float64 { return float64(s.CacheBytes) }},
		{"osmia_storage_open_files", r.reg.RegisterOsmiaStorageOpenFilesFunc, func(s Storage) float64 { return float64(s.OpenFiles) }},
		{"osmia_storage_deleted_data_oldest_age_seconds", r.reg.RegisterOsmiaStorageDeletedDataOldestAgeSecondsFunc, func(s Storage) float64 { return s.DeletedDataOldestAge.Seconds() }},
		{"osmia_storage_unverified_oldest_age_seconds", r.reg.RegisterOsmiaStorageUnverifiedOldestAgeSecondsFunc, func(s Storage) float64 { return s.UnverifiedOldestAge.Seconds() }},
		{"osmia_storage_deleted_data_files", r.reg.RegisterOsmiaStorageDeletedDataFilesFunc, func(s Storage) float64 { return float64(s.DeletedDataFiles) }},
		{"osmia_storage_value_garbage_bytes", r.reg.RegisterOsmiaStorageValueGarbageBytesFunc, func(s Storage) float64 { return float64(s.ValueGarbageBytes) }},
	}
	for _, v := range values {
		if err := v.register(r.storageValue(v.get)); err != nil {
			return fmt.Errorf("register %s: %w", v.name, err)
		}
	}
	err := r.reg.RegisterOsmiaStorageStepBytesTotalFunc(func(add func(kind string, n float64)) error {
		s, _, err := r.readStorage()
		for _, b := range s.StepBytes {
			add(b.Kind, float64(b.Bytes))
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("register osmia_storage_step_bytes_total: %w", err)
	}
	err = r.reg.RegisterOsmiaStoragePinnedBytesFunc(func(add func(kind string, n float64)) error {
		s, ok, err := r.readStorage()
		if !ok {
			return err
		}
		add("memory", float64(s.PinnedMemoryBytes))
		add("disk", float64(s.PinnedDiskBytes))
		return nil
	})
	if err != nil {
		return fmt.Errorf("register osmia_storage_pinned_bytes: %w", err)
	}
	err = r.reg.RegisterOsmiaStorageFilesFunc(func(add func(kind string, n float64)) error {
		s, ok, err := r.readStorage()
		if !ok {
			return err
		}
		add("data", float64(s.DataFiles))
		add("value", float64(s.ValueFiles))
		return nil
	})
	if err != nil {
		return fmt.Errorf("register osmia_storage_files: %w", err)
	}
	return nil
}
