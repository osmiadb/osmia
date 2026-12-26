package commithistory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
)

const trimTaskName = "commit history trim"

// Pool owns the periodic age-trim maintenance task shared by all CommitHistory
// instances on one node (every shard replica and RefKV).
//
// Members are stored in a slice and trimmed in registration order so iteration
// is deterministic.
type Pool struct {
	mu      sync.Mutex
	members []*CommitHistory
	task    *background.Task
	clk     clock.Clock
	onFail  func(error)
}

// NewPool returns a Pool that schedules trim runs on clk and reports task
// errors through onFail.
func NewPool(clk clock.Clock, onFail func(error)) *Pool {
	if clk == nil {
		clk = clock.Real{}
	}
	if onFail == nil {
		onFail = func(error) {}
	}
	return &Pool{clk: clk, onFail: onFail}
}

// Add registers h to be trimmed by p.
func (p *Pool) Add(h *CommitHistory) {
	if h == nil {
		return
	}
	p.mu.Lock()
	p.members = append(p.members, h)
	p.mu.Unlock()
}

// Start registers the 30 s Maintenance trim task on ex and schedules its first
// run one full SegmentSpan after start so opening a node remains quiet.
func (p *Pool) Start(ex *background.Executor) {
	if ex == nil {
		return
	}
	t := ex.Register(trimTaskName, background.Maintenance, p.step, p.onFail)
	p.mu.Lock()
	p.task = t
	p.mu.Unlock()
	t.Schedule(p.clk.Now().Add(SegmentSpan))
}

// Close stops the periodic trim task if started.
func (p *Pool) Close() error {
	p.mu.Lock()
	t := p.task
	p.task = nil
	p.mu.Unlock()
	if t == nil {
		return nil
	}
	if err := t.Close(); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("close the background task %s: %w", trimTaskName, err)
	}
	return nil
}

// Trim drops expired segments from every registered CommitHistory in order.
func (p *Pool) Trim() {
	p.mu.Lock()
	members := slices.Clone(p.members)
	p.mu.Unlock()
	for _, h := range members {
		h.Trim()
	}
}

func (p *Pool) step(context.Context) (background.Next, error) {
	p.Trim()
	return background.Next{At: p.clk.Now().Add(SegmentSpan)}, nil
}
