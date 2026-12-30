package consumercheck

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestCheckDefsValidatesCreateAlterAndAttaches(t *testing.T) {
	spec, ok := workload.ConsumerSpecOf(workload.CwWorkName)
	if !ok {
		t.Fatalf("missing workload consumer spec %s", workload.CwWorkName)
	}
	alter, ok := workload.ConsumerAlterOf(workload.CwWorkName)
	if !ok {
		t.Fatalf("missing workload consumer alter %s", workload.CwWorkName)
	}
	const (
		cid catalog.ObjectID = 42
		sid catalog.ObjectID = 10
	)
	parseCreate := func() *syntax.CreateConsumer {
		p, err := syntax.Parse("CREATE CONSUMER " + spec.Name + " ON " + spec.Stream)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement.(*syntax.CreateConsumer)
	}
	parseAlter := func() *syntax.AlterConsumer {
		p, err := syntax.Parse(alter.SQL)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement.(*syntax.AlterConsumer)
	}
	wantDef := func() *catalog.Consumer {
		d := spec.Def
		d.ID, d.Stream, d.StreamName = cid, sid, spec.Stream
		return &d
	}
	run := func(
		cc Checker,
		created map[string]*syntax.CreateConsumer,
		altered []*syntax.AlterConsumer,
		names map[string]catalog.ObjectID,
		defs map[catalog.ObjectID]*catalog.Consumer,
		streamNames map[string]catalog.ObjectID,
	) []string {
		var vs []string
		CheckDefs(&cc, created, altered, names, defs, streamNames, func(inv, format string, args ...any) {
			vs = append(vs, inv+": "+format)
		})
		return vs
	}

	// Clean create.
	cc := NewChecker()
	createStmt := parseCreate()
	if vs := run(cc, map[string]*syntax.CreateConsumer{spec.Name: createStmt}, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: wantDef()}, map[string]catalog.ObjectID{spec.Stream: sid}); len(vs) != 0 {
		t.Fatalf("clean create violations = %v, want none", vs)
	}
	if !AttachesConsumer(map[string]*syntax.CreateConsumer{spec.Name: createStmt}, &catalog.Stream{Consumers: []catalog.AttachedConsumer{{Name: spec.Name}}}) {
		t.Fatal("AttachesConsumer = false, want true")
	}
	if AttachesConsumer(map[string]*syntax.CreateConsumer{spec.Name: createStmt}, &catalog.Stream{Consumers: []catalog.AttachedConsumer{{Name: "other"}}}) {
		t.Fatal("AttachesConsumer = true for unrelated consumer, want false")
	}

	// Create without statement.
	if vs := run(cc, nil, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: wantDef()}, nil); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "no statement of the batch creates") }) {
		t.Fatalf("uncreated name violations = %v, want TX-2", vs)
	}

	// Create with wrong stream ID.
	if vs := run(cc, map[string]*syntax.CreateConsumer{spec.Name: createStmt}, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: wantDef()}, map[string]catalog.ObjectID{spec.Stream: sid + 1}); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "on the Stream") }) {
		t.Fatalf("wrong stream violations = %v, want TX-2", vs)
	}

	// Create with mismatched definition (including completed_max_age / completed_max_bytes).
	if spec.Def.CompletedMaxAge != opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros) || spec.Def.CompletedMaxSize != opt.Some(catalog.CompletedMaxSizeDefaultBytes) {
		t.Fatalf("ConsumerSpec completed defaults = (%+v, %+v), want (%d, %d)", spec.Def.CompletedMaxAge, spec.Def.CompletedMaxSize, catalog.ConsumerCompletedMaxAgeDefaultMicros, catalog.CompletedMaxSizeDefaultBytes)
	}
	badDef := wantDef()
	badDef.MaxDeliver++
	if vs := run(cc, map[string]*syntax.CreateConsumer{spec.Name: createStmt}, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: badDef}, map[string]catalog.ObjectID{spec.Stream: sid}); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "with the definition") }) {
		t.Fatalf("bad create def violations = %v, want TX-2", vs)
	}
	badAge := wantDef()
	badAge.CompletedMaxAge = opt.Some[ids.DurationMicros](0)
	if vs := run(cc, map[string]*syntax.CreateConsumer{spec.Name: createStmt}, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: badAge}, map[string]catalog.ObjectID{spec.Stream: sid}); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "with the definition") }) {
		t.Fatalf("bad completed_max_age create def violations = %v, want TX-2", vs)
	}
	badSize := wantDef()
	badSize.CompletedMaxSize = opt.Some[uint64](catalog.CompletedMaxSizeMinBytes)
	if vs := run(cc, map[string]*syntax.CreateConsumer{spec.Name: createStmt}, nil, map[string]catalog.ObjectID{spec.Name: cid}, map[catalog.ObjectID]*catalog.Consumer{cid: badSize}, map[string]catalog.ObjectID{spec.Stream: sid}); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "with the definition") }) {
		t.Fatalf("bad completed_max_bytes create def violations = %v, want TX-2", vs)
	}

	// Clean alter, mismatched alter, and unexpected write.
	oldDef := *wantDef()
	cc.defs[ids.ObjectID(cid)] = &oldDef
	cc.names[ids.ObjectID(cid)] = spec.Name
	alteredDef := oldDef
	alter.Apply(&alteredDef)
	alterStmt := parseAlter()
	if vs := run(cc, nil, []*syntax.AlterConsumer{alterStmt}, nil, map[catalog.ObjectID]*catalog.Consumer{cid: &alteredDef}, nil); len(vs) != 0 {
		t.Fatalf("clean alter violations = %v, want none", vs)
	}
	wrongAlter := alteredDef
	wrongAlter.MaxDeliver++
	if vs := run(cc, nil, []*syntax.AlterConsumer{alterStmt}, nil, map[catalog.ObjectID]*catalog.Consumer{cid: &wrongAlter}, nil); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "changes the Consumer") }) {
		t.Fatalf("bad alter def violations = %v, want TX-2", vs)
	}
	if vs := run(cc, nil, nil, nil, map[catalog.ObjectID]*catalog.Consumer{cid: &alteredDef}, nil); !slices.ContainsFunc(vs, func(s string) bool { return strings.Contains(s, "no statement of the batch changes") }) {
		t.Fatalf("unexpected alter violations = %v, want TX-2", vs)
	}
}
