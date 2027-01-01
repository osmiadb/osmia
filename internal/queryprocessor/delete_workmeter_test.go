package queryprocessor

import (
	"context"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type deleteWorkStorage struct {
	Storage
	catGets     uint64
	catDescGets uint64
}

func (s *deleteWorkStorage) reset() {
	s.catGets = 0
	s.catDescGets = 0
}

func (s *deleteWorkStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return deleteWorkView{View: v, s: s}, nil
}

type deleteWorkView struct {
	View
	s *deleteWorkStorage
}

func (v deleteWorkView) Get(key []byte) ([]byte, bool, error) {
	if k, ok := keys.KindOf(key); ok && k.Catalog() {
		v.s.catGets++
		if k == keys.Descriptor {
			v.s.catDescGets++
		}
	}
	return v.View.Get(key)
}

type deleteCommitSpy struct {
	Adjudicator
	commits    int
	streamOps  int
	deleteMuts uint64
}

func (s *deleteCommitSpy) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	s.commits++
	s.streamOps += len(req.StreamOps)
	for _, m := range req.Mutations {
		if _, ok := m.(logentry.TableDelete); ok {
			s.deleteMuts++
		}
	}
	s.deleteMuts += uint64(len(req.BitmapEdits))
	return s.Adjudicator.Commit(ctx, req)
}

func TestWorkDeleteIndependentOfStreamsAndQueues(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	workmeter.Check(t, "catalog descriptor Gets", sizes, workmeter.Flat{Slack: 0}, func(m int) uint64 {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		steps := make([]Step, 0, m+1)
		steps = append(steps, step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"))
		for i := range m {
			if i%2 == 0 {
				steps = append(steps, step(fmt.Sprintf("CREATE STREAM s_%d (k INT64)", i)))
			} else {
				steps = append(steps, step(fmt.Sprintf("CREATE QUEUE q_%d (k INT64)", i)))
			}
		}
		const batchSize = 25
		for start := 0; start < len(steps); start += batchSize {
			end := min(start+batchSize, len(steps))
			if _, _, err := p.ExecuteCatalogTx(t.Context(), steps[start:end], nil, nil); err != nil {
				t.Fatalf("create schema objects (m=%d): %v", m, err)
			}
		}
		ins := make([]Step, 0, 10)
		for i := 1; i <= 10; i++ {
			ins = append(ins, step(fmt.Sprintf("INSERT INTO t (id, v) VALUES (%d, %d)", i, i)))
		}
		batch(t, p, ins...)

		counter := &deleteWorkStorage{Storage: p.storage}
		origStorage := p.storage
		p.storage = counter
		defer func() { p.storage = origStorage }()

		spy := &deleteCommitSpy{Adjudicator: p.adj}
		origAdj := p.adj
		p.adj = spy
		defer func() { p.adj = origAdj }()

		counter.reset()
		res := batch(t, p, step("DELETE FROM t WHERE id <= 5"))
		if got, ok := res[0].ChangedCount.Get(); !ok || got != 5 {
			t.Fatalf("m=%d deleted = (%d, %v), want (5, true)", m, got, ok)
		}
		if spy.commits != 1 {
			t.Fatalf("m=%d commits = %d, want 1", m, spy.commits)
		}
		if spy.streamOps != 0 {
			t.Fatalf("m=%d StreamOps = %d, want 0", m, spy.streamOps)
		}
		if spy.deleteMuts == 0 {
			t.Fatalf("m=%d deleteMuts = 0, want > 0", m)
		}
		return counter.catDescGets
	})
}

func TestWorkDeleteProportionalToRows(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	var mutCounts [2]uint64
	var catCounts [2]uint64
	idx := 0
	workmeter.Check(t, "row and index delete mutations", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
		e := newEnv(t, true)
		p := e.start(t, &fixedClock{t0})
		batch(t, p, step("CREATE TABLE t (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"))
		ins := make([]Step, 0, n)
		for i := 1; i <= n; i++ {
			ins = append(ins, step(fmt.Sprintf("INSERT INTO t (id, v) VALUES (%d, %d)", i, i)))
		}
		batch(t, p, ins...)

		counter := &deleteWorkStorage{Storage: p.storage}
		origStorage := p.storage
		p.storage = counter
		defer func() { p.storage = origStorage }()

		spy := &deleteCommitSpy{Adjudicator: p.adj}
		origAdj := p.adj
		p.adj = spy
		defer func() { p.adj = origAdj }()

		counter.reset()
		res := batch(t, p, step("DELETE FROM t"))
		if got, ok := res[0].ChangedCount.Get(); !ok || got != uint64(n) {
			t.Fatalf("n=%d deleted = (%d, %v), want (%d, true)", n, got, ok, n)
		}
		if spy.commits != 1 {
			t.Fatalf("n=%d commits = %d, want 1", n, spy.commits)
		}
		if spy.streamOps != 0 {
			t.Fatalf("n=%d StreamOps = %d, want 0", n, spy.streamOps)
		}
		if idx < 2 {
			mutCounts[idx] = spy.deleteMuts
			catCounts[idx] = counter.catGets
			idx++
		}
		return spy.deleteMuts
	})
	if catCounts[0] != catCounts[1] {
		t.Fatalf("catalog Gets grew with rows: small=%d large=%d, want flat (slack 0)", catCounts[0], catCounts[1])
	}
	if mutCounts[0] == 0 || mutCounts[1] == 0 {
		t.Fatalf("delete mutations = %v, want non-zero", mutCounts)
	}
}
