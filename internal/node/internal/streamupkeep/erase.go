package streamupkeep

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

const eraseTaskName = "stream rewrite"

// EraseNotifier connects Stream Store stamp callbacks registered during shard
// open to the Runner started afterward without placing synchronization state
// in the node hub package.
type EraseNotifier struct {
	fn atomic.Pointer[func()]
}

// Bind installs fn as the callback invoked by Notify.
func (n *EraseNotifier) Bind(fn func()) {
	n.fn.Store(&fn)
}

// Notify invokes the bound callback, if any.
func (n *EraseNotifier) Notify() {
	if fn := n.fn.Load(); fn != nil {
		(*fn)()
	}
}

// ScheduleErase records that a segment received a range-delete erasure stamp
// and arms the stream rewrite task no later than stream.TailRotateAge from now.
func (r *Runner) ScheduleErase() {
	r.eraseDirty.Store(true)
	if t := r.erase.Load(); t != nil {
		t.Schedule(r.uptimeWake(stream.TailRotateAge))
	}
}

// WakeErase wakes the stream rewrite task immediately.
func (r *Runner) WakeErase() {
	r.eraseDirty.Store(true)
	if t := r.erase.Load(); t != nil {
		t.Wake()
	}
}

func (r *Runner) eraseStep(ctx context.Context) (background.Next, error) {
	if ctx.Err() != nil {
		return background.Next{}, ctx.Err()
	}
	sh := r.shards[r.eraseShard].shard
	res, err := sh.Machine.MaintainStreams()
	if err != nil {
		return background.Next{}, fmt.Errorf("maintain stream segments of shard %q: %w", sh.ID, err)
	}
	if res.RoomBlocked {
		r.eraseRoomBlocked = true
	}
	if res.NeedsCheckpoint && !r.eraseCheckpointed {
		r.eraseCheckpointed = true
		if err := r.checkpoint(); err != nil {
			return background.Next{}, fmt.Errorf("checkpoint for stream erasure on shard %q: %w", sh.ID, err)
		}
		return background.Next{More: true}, nil
	}
	if wait, ok := res.NextAfter.Get(); ok {
		if cur, has := r.eraseDue.Get(); !has || wait < cur {
			r.eraseDue = opt.Some(wait)
		}
	}
	r.eraseShard++
	r.eraseCheckpointed = false
	if r.eraseShard < len(r.shards) {
		return background.Next{More: true}, nil
	}
	r.eraseShard = 0
	blocked := r.eraseRoomBlocked
	r.eraseRoomBlocked = false
	due := r.eraseDue
	r.eraseDue = opt.None[time.Duration]()
	if r.eraseDirty.Swap(false) {
		return background.Next{More: true}, nil
	}
	if blocked {
		return background.Next{After: storagefixed.RoomRetryInterval}, nil
	}
	if wait, ok := due.Get(); ok {
		if wait <= 0 {
			return background.Next{After: retryInterval}, nil
		}
		return background.Next{At: r.uptimeWake(wait)}, nil
	}
	return background.Next{}, nil
}

func (r *Runner) closeErase() error {
	t := r.erase.Load()
	if t == nil {
		return nil
	}
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", eraseTaskName, err)
	}
	return nil
}
