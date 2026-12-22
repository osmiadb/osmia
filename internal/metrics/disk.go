package metrics

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/opt"
)

// Disk holds the live values of osmia_disk_free_bytes,
// osmia_disk_write_stop_bytes, and osmia_disk_space_low.
type Disk struct {
	FreeBytes      opt.Val[uint64]
	WriteStopBytes uint64
	SpaceLow       bool
}

// ObserveDisk makes osmia_disk_write_stop_bytes and osmia_disk_space_low read
// from read on each scrape. When registerFree is true (durable mode with
// supported Statfs), it also registers osmia_disk_free_bytes.
func (r *Registry) ObserveDisk(registerFree bool, read func() Disk) error {
	r.disk.Store(&read)
	if registerFree && r.diskFreeRegistered.CompareAndSwap(false, true) {
		if err := r.reg.RegisterOsmiaDiskFreeBytesFunc(func() (float64, error) {
			if f := r.disk.Load(); f != nil {
				if v, ok := (*f)().FreeBytes.Get(); ok {
					return float64(v), nil
				}
			}
			return 0, nil
		}); err != nil {
			r.diskFreeRegistered.Store(false)
			return fmt.Errorf("register osmia_disk_free_bytes: %w", err)
		}
	}
	return nil
}

func (r *Registry) registerDisk() error {
	if err := r.reg.RegisterOsmiaDiskWriteStopBytesFunc(func() (float64, error) {
		if f := r.disk.Load(); f != nil {
			return float64((*f)().WriteStopBytes), nil
		}
		return 0, nil
	}); err != nil {
		return fmt.Errorf("register osmia_disk_write_stop_bytes: %w", err)
	}
	if err := r.reg.RegisterOsmiaDiskSpaceLowFunc(func() (float64, error) {
		if f := r.disk.Load(); f != nil && (*f)().SpaceLow {
			return 1, nil
		}
		return 0, nil
	}); err != nil {
		return fmt.Errorf("register osmia_disk_space_low: %w", err)
	}
	return nil
}
