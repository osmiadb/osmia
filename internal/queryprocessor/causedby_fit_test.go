package queryprocessor

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

const testResponseMaxBytes = 64 << 20

func encodeTestValue(t *testing.T, v types.Value) *osmiav1.Value {
	t.Helper()
	if v.IsNull() {
		return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
	}
	switch v.Kind() {
	case types.Bytes:
		return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: []byte(v.AsBytes())}}
	case types.UUID:
		return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: v.AsUUID().String()}}
	case types.Array:
		elems := v.Elems()
		out := make([]*osmiav1.Value, len(elems))
		for i, e := range elems {
			out[i] = encodeTestValue(t, e)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{Values: out}}}
	case types.Int64, types.String, types.Bool, types.Uint64, types.Float64, types.Decimal, types.Timestamp, types.Date, types.Interval, types.JSON, types.Struct, types.Map, types.Nominal:
		t.Fatalf("unexpected value kind %v in fit test", v.Kind())
		return nil
	default:
		t.Fatalf("unexpected value kind %v in fit test", v.Kind())
		return nil
	}
}

func encodeStepResults(t *testing.T, rs []exec.Result) *osmiav1.ExecuteTxResponse {
	t.Helper()
	out := make([]*osmiav1.StepResult, len(rs))
	for i, r := range rs {
		cols := make([]*osmiav1.Column, len(r.Columns))
		for j, c := range r.Columns {
			cols[j] = &osmiav1.Column{Name: c.Name, Type: c.Type.String()}
		}
		rows := make([]*osmiav1.Row, len(r.Rows))
		for j, row := range r.Rows {
			vals := make([]*osmiav1.Value, len(row))
			for k, v := range row {
				vals[k] = encodeTestValue(t, v)
			}
			rows[j] = &osmiav1.Row{Values: vals}
		}
		out[i] = &osmiav1.StepResult{Rows: &osmiav1.ResultSet{Columns: cols, Rows: rows}}
	}
	return &osmiav1.ExecuteTxResponse{Results: out}
}

func testFitResponse(t *testing.T) func([]exec.Result) error {
	return func(rs []exec.Result) error {
		if n := proto.Size(encodeStepResults(t, rs)); n > testResponseMaxBytes {
			return dberr.New(reasons.SizeLimitExceeded, "response too large", dberr.Field(reasons.MetadataLimit, "response"))
		}
		return nil
	}
}

func execEmitCausedBy(t *testing.T, p *Processor, sql string) exec.Result {
	t.Helper()
	s, err := p.snapshot(t.Context(), 0, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	tx := txn.New(s, p.txLeader(nil), newRequest(t.Context(), tenant.Key{}))
	defer func() { _ = tx.Close() }()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: tx.Catalog(), Reads: tx.Catalog()}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	acct, err := tx.BeginStatement(0)
	if err != nil {
		t.Fatal(err)
	}
	res, err := exec.Execute(tx, acct, plan.Build(bound.Statement), bind.Values(), p.lead)
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
	if res.Complete == nil {
		t.Fatalf("expected deferred Complete function for %q", sql)
	}
	return res
}

// TestCausedByCompleteRunsBeforeFitExact64MiB verifies that complete populates
// RETURNING _caused_by before Batch.Fit enforces the 64 MiB Protobuf response
// limit, so a response that fits before completion fails with
// SIZE_LIMIT_EXCEEDED(limit="response") once _caused_by pushes it 1 byte over
// 64 MiB, and commits cleanly at exactly 64 MiB.
func TestCausedByCompleteRunsBeforeFitExact64MiB(t *testing.T) {
	arrUUID, err := types.ArrayOf(types.Of(types.UUID))
	if err != nil {
		t.Fatal(err)
	}
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM ev (k INT64)"))
	emitSQL := "EMIT INTO ev (k) VALUES (1) RETURNING _caused_by"

	causes := make([][16]byte, 100)
	for i := range causes {
		causes[i] = [16]byte{0xca, byte(i >> 8), byte(i)}
	}
	makeResults := func(padLen int, emitRes exec.Result) []exec.Result {
		padRes := exec.Result{
			Columns: []exec.Column{{Name: "pad", Type: types.Of(types.Bytes)}},
			Rows:    [][]types.Value{{types.BytesValue(strings.Repeat("x", padLen))}},
		}
		return []exec.Result{padRes, emitRes}
	}

	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	baseRes := execEmitCausedBy(t, p, emitSQL)
	if !baseRes.Columns[0].Type.Equal(arrUUID) {
		t.Fatalf("column type = %s, want %s", baseRes.Columns[0].Type, arrUUID)
	}
	baseSize := proto.Size(encodeStepResults(t, makeResults(16, baseRes)))
	completed := makeResults(16, baseRes)
	if _, err := completed[1].Complete(t.Context(), []commitrequest.AssignedEmit{{Seq: ids.StreamSeq(1), EmittedAt: at, VisibleAt: at}}, causes); err != nil {
		t.Fatal(err)
	}
	if got := len(completed[1].Rows[0][0].Elems()); got != len(causes) {
		t.Fatalf("completed _caused_by len = %d, want %d", got, len(causes))
	}
	delta := proto.Size(encodeStepResults(t, completed)) - baseSize
	if delta <= 0 {
		t.Fatalf("expected positive protobuf size delta from _caused_by, got %d", delta)
	}

	fitFn := testFitResponse(t)
	for _, over := range []int{0, 1} {
		padLen := testResponseMaxBytes + over - (baseSize + delta - 16)
		for range 4 {
			trial := makeResults(padLen, execEmitCausedBy(t, p, emitSQL))
			if _, err := trial[1].Complete(t.Context(), []commitrequest.AssignedEmit{{Seq: ids.StreamSeq(1), EmittedAt: at, VisibleAt: at}}, causes); err != nil {
				t.Fatal(err)
			}
			diff := (testResponseMaxBytes + over) - proto.Size(encodeStepResults(t, trial))
			if diff == 0 {
				break
			}
			padLen += diff
		}

		out := makeResults(padLen, execEmitCausedBy(t, p, emitSQL))
		preSize := proto.Size(encodeStepResults(t, out))
		if preSize >= testResponseMaxBytes {
			t.Fatalf("over=%d: pre-completion size %d already >= %d", over, preSize, testResponseMaxBytes)
		}
		if err := fitFn(out); err != nil {
			t.Fatalf("over=%d: pre-completion fit failed: %v", over, err)
		}
		err = complete(t.Context(), out, []commitrequest.AssignedEmit{{Seq: ids.StreamSeq(1), EmittedAt: at, VisibleAt: at}}, causes, fitFn)
		if over == 0 {
			if err != nil {
				t.Fatalf("exact 64 MiB response failed: %v", err)
			}
			if got := proto.Size(encodeStepResults(t, out)); got != testResponseMaxBytes {
				t.Fatalf("exact size = %d, want %d", got, testResponseMaxBytes)
			}
			continue
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.SizeLimitExceeded {
			t.Fatalf("64 MiB + 1 response err = %v, want SIZE_LIMIT_EXCEEDED", err)
		}
		if lim, _ := de.Value(reasons.MetadataLimit); lim != "response" {
			t.Fatalf("limit metadata = %q, want response", lim)
		}
	}
}

// TestExecuteBatchFailedFitAfterCompleteCommitsNothing verifies that when
// Batch.Fit passes before completion and fails after r.Complete populates
// RETURNING _caused_by, ExecuteBatch returns Fit's error and emits no event.
func TestExecuteBatchFailedFitAfterCompleteCommitsNothing(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM ev (k INT64)"))
	calls := 0
	_, _, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT INTO ev (k) VALUES (1) RETURNING k, _caused_by")},
		Fit: func(rs []exec.Result) error {
			calls++
			if calls == 1 {
				if !rs[0].Rows[0][1].IsNull() {
					t.Errorf("first Fit saw non-null _caused_by: %v", rs[0].Rows[0][1])
				}
				return nil
			}
			if rs[0].Rows[0][1].IsNull() {
				t.Errorf("second Fit saw null _caused_by")
			}
			return dberr.New(reasons.SizeLimitExceeded, "forced fit failure after complete", dberr.Field(reasons.MetadataLimit, "response"))
		},
		Auth: DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if got := errorReason(err); got != reasons.SizeLimitExceeded {
		t.Fatalf("ExecuteBatch err = %v, want SIZE_LIMIT_EXCEEDED", err)
	}
	if calls != 2 {
		t.Fatalf("Fit called %d times, want 2", calls)
	}
	res := query(t, p, "SELECT count(*) FROM ev")
	if got := res.Rows[0][0].AsInt64(); got != 0 {
		t.Fatalf("ev has %d events after failed post-Complete Fit, want 0", got)
	}
}

type causedByCompletionSpy struct {
	Adjudicator
	ops []commitrequest.StreamOp
}

func (s *causedByCompletionSpy) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	s.ops = req.StreamOps
	if ec, ok := req.EmitCompletion.Get(); ok {
		ae := commitrequest.AssignedEmits{
			CommitPos: commitrequest.CommitPos{},
			Emits:     []commitrequest.AssignedEmit{{Seq: ids.StreamSeq(1), EmittedAt: t0, VisibleAt: t0}},
		}
		err, matched := ec.Match(commitrequest.EmitCompletionCases[error]{
			Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) error {
				return fn(ctx, ae)
			},
			Record: func(_ commitrequest.Mark, fn func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) error {
				_, rerr := fn(ctx, ae)
				return rerr
			},
		})
		if !matched {
			return commitrequest.Answer{}, errors.New("uninitialized EmitCompletion")
		}
		if err != nil {
			return commitrequest.Answer{}, err
		}
	}
	return commitrequest.Answer{Kind: commitrequest.Committed, LSN: req.Snapshot}, nil
}

// TestExecuteBatchPopulatesReturnedCausedBy verifies that ExecuteBatch wires
// the caused_by slice derived by txn through CompleteEmits and complete into
// RETURNING _caused_by and attaches the same slice to StreamEmit.
func TestExecuteBatchPopulatesReturnedCausedBy(t *testing.T) {
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE STREAM src (k INT64)"),
		step("CREATE CONSUMER w ON src"),
		step("CREATE STREAM dst (k INT64)"),
	)
	wID := nameIn(t, lastState(t, e), catalog.PublicID, "w")
	id1 := [16]byte{0x11, 15: 0xaa}
	id2 := [16]byte{0x22, 15: 0xbb}
	encode := func(id [16]byte, tok uint64) string {
		r, err := streamkey.EncodeReceipt(streamkey.Receipt{
			Kind:     streamkey.ReceiptDelivery,
			ObjectID: wID,
			EventID:  id,
			Token:    streamkey.NewReceiptToken(tok),
			Tenant:   keyspace.NoTenant(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r1, r2 := encode(id1, 1), encode(id2, 2)

	origAdj := p.adj
	spy := &causedByCompletionSpy{Adjudicator: origAdj}
	p.adj = spy
	defer func() { p.adj = origAdj }()

	results, _, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{
			step("ACK ON w $p1", types.StringValue(r1)),
			step("ACK ON w $p1", types.StringValue(r2)),
			step("EMIT INTO dst (k) VALUES (1) RETURNING k, _caused_by"),
		},
		Auth: DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("ExecuteBatch failed: %v", err)
	}
	wantIDs := [][16]byte{id1, id2}
	if len(spy.ops) != 3 {
		t.Fatalf("StreamOps len = %d, want 3", len(spy.ops))
	}
	emitOp, ok := spy.ops[2].(commitrequest.StreamEmit)
	if !ok {
		t.Fatalf("StreamOps[2] = %T, want commitrequest.StreamEmit", spy.ops[2])
	}
	if !reflect.DeepEqual(emitOp.Event.CausedBy, wantIDs) {
		t.Fatalf("StreamEmit.Event.CausedBy = %x, want %x", emitOp.Event.CausedBy, wantIDs)
	}
	elems := results[2].Rows[0][1].Elems()
	if len(elems) != 2 || elems[0].AsUUID() != uuid.UUID(id1) || elems[1].AsUUID() != uuid.UUID(id2) {
		t.Fatalf("RETURNING _caused_by = %v, want [%s %s]", elems, uuid.UUID(id1), uuid.UUID(id2))
	}
}
