package harness

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

// settlementSteps returns the statements that settle the deliveries of
// settlements in a batch: ACK, NAK, DEFER, and TERM ON their targets. Only
// these go in a batch.
func settlementSteps(settlements []history.Settlement) ([]*osmiav1.SqlStep, error) {
	out := make([]*osmiav1.SqlStep, len(settlements))
	for i, s := range settlements {
		receipt := &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: s.Receipt}}
		step := &osmiav1.SqlStep{Params: map[string]*osmiav1.Value{"receipt": receipt}}
		on := " ON " + s.Target + " $receipt"
		switch s.Action {
		case history.SettleAck:
			step.Sql = "ACK" + on
		case history.SettleNak:
			step.Sql = "NAK" + on
			if d := protoDelay(s.DelayMicros); d != nil {
				step.Sql += " DELAY $delay"
				step.Params["delay"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: d}}
			}
		case history.SettleDefer:
			step.Sql = "DEFER" + on + " DELAY $delay"
			d := protoDelay(s.DelayMicros)
			if d == nil {
				d = durationpb.New(0)
			}
			step.Params["delay"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: d}}
		case history.SettleTerm:
			step.Sql = "TERM" + on
		default:
			return nil, fmt.Errorf("a settlement of a batch has the action %q, which a batch does not take", s.Action)
		}
		out[i] = step
	}
	return out, nil
}

// sendSettlement sends the settlement or the extension s on its own: an
// ACK, a NAK, a DEFER, or a TERM in a batch of the tenant of s, and an extension with
// Extend. It returns the error of the request.
func sendSettlement(ctx context.Context, db osmiav1connect.DatabaseServiceClient, s history.Settlement) error {
	switch s.Action {
	case history.SettleExtend:
		_, err := db.Extend(ctx, &osmiav1.ExtendRequest{Tenant: check.RequestTenant(s.Tenant), Receipt: s.Receipt, Target: &osmiav1.ExtendRequest_Delivery{Delivery: s.Target}})
		return err
	case history.SettleExtendScheduled:
		_, err := db.Extend(ctx, &osmiav1.ExtendRequest{Tenant: check.RequestTenant(s.Tenant), Receipt: s.Receipt, Target: &osmiav1.ExtendRequest_Scheduled{Scheduled: s.Target}})
		return err
	}
	steps, err := settlementSteps([]history.Settlement{s})
	if err != nil {
		return err
	}
	_, err = db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(s.Tenant), Steps: steps})
	return err
}

// deliveryTenant returns the tenant ref of the delivery msg (sqlmodel.TenantRef), or
// "" for an event with no tenant.
func deliveryTenant(msg *osmiav1.DeliveredMessage) string {
	tn := msg.GetTenant()
	if tn == nil {
		return ""
	}
	name := strings.TrimPrefix(tn.GetType(), "public.")
	if name == sqlmodel.TenantTypeName {
		return tn.GetId()
	}
	return name + sqlmodel.TenantRefSep + tn.GetId()
}

// protoDelay returns the DELAY of a NAK of micros microseconds, or nil for
// none.
func protoDelay(micros *int64) *durationpb.Duration {
	if micros == nil {
		return nil
	}
	return durationpb.New(time.Duration(*micros) * time.Microsecond)
}

// emitReturning is the RETURNING of the statement of an Emit, which gives
// its EmitResult.
const emitReturning = " RETURNING _event_id, _seq, _receipt"

// emitSteps returns the EMIT statement of each of emits, which returns the
// values of its EmitResult. A headers map with no entry gives no header, and
// an ordering key of NULL none, as an empty field of the Emit does.
func emitSteps(emits []history.Emit) []*osmiav1.SqlStep {
	str := func(v string) *osmiav1.Value { return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: v}} }
	out := make([]*osmiav1.SqlStep, len(emits))
	for i, e := range emits {
		headers := &osmiav1.MapValue{}
		for _, k := range slices.Sorted(maps.Keys(e.Headers)) {
			headers.Entries = append(headers.Entries, &osmiav1.MapEntry{Key: str(k), Value: str(e.Headers[k])})
		}
		orderingKey := &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
		if e.OrderingKey != "" {
			orderingKey = str(e.OrderingKey)
		}
		params := map[string]*osmiav1.Value{
			"type":         str(e.Type),
			"ordering_key": orderingKey,
			"headers":      {Kind: &osmiav1.Value_MapValue{MapValue: headers}},
			"payload":      {Kind: &osmiav1.Value_BytesValue{BytesValue: e.Payload}},
		}
		sql := "EMIT INTO " + e.Stream + " (type, payload) VALUES ($type, $payload) ORDERING KEY $ordering_key HEADERS $headers"
		switch {
		case e.VisibleAt != nil:
			sql += " VISIBLE AT $visible_at"
			params["visible_at"] = &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: timestamppb.New(*e.VisibleAt)}}
		case e.VisibleAfter != nil:
			sql += " VISIBLE AFTER $visible_after"
			params["visible_after"] = &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: durationpb.New(time.Duration(*e.VisibleAfter) * time.Microsecond)}}
		}
		if e.Name != "" {
			sql += " NAMED $name"
			params["name"] = str(e.Name)
			if e.IgnoreConflict {
				sql += " ON CONFLICT IGNORE"
			}
		}
		out[i] = &osmiav1.SqlStep{Sql: sql + emitReturning, Params: params}
	}
	return out
}

// emitResultOf returns what the server gave the event of an Emit, in r, the
// result of its statement.
func emitResultOf(r *osmiav1.StepResult) history.EmitResult {
	rows := r.GetRows().GetRows()
	if len(rows) == 0 {
		return history.EmitResult{Ignored: true}
	}
	v := rows[0].GetValues()
	return history.EmitResult{EventID: v[0].GetUuidValue(), Seq: v[1].GetUint64Value(), Receipt: v[2].GetStringValue()}
}

// protoStep returns the statement st as a SqlStep of osmia.v1.
func protoStep(st history.Step) (*osmiav1.SqlStep, error) {
	params, err := sqlmodel.ProtoParams(st.Params)
	if err != nil {
		return nil, err
	}
	out := &osmiav1.SqlStep{Sql: st.SQL, Params: params, PageSize: st.PageSize, PageToken: st.PageToken}
	if len(st.StepParams) > 0 {
		stepParams := make(map[string]*osmiav1.StepRef, len(st.StepParams))
		for k, ref := range st.StepParams {
			if k == "" {
				return nil, fmt.Errorf("a step_params entry has an empty parameter name")
			}
			if ref.Projection == nil {
				return nil, fmt.Errorf("the step_params entry %q has no projection", k)
			}
			pref, perr := ref.Match(history.StepProjectionCases[func() (*osmiav1.StepRef, error)]{
				SingleColumn: func(p history.SingleColumn) func() (*osmiav1.StepRef, error) {
					return func() (*osmiav1.StepRef, error) {
						if p.Name == "" {
							return nil, fmt.Errorf("the step_params entry %q has an empty column name", k)
						}
						return &osmiav1.StepRef{Step: ref.Step, Projection: &osmiav1.StepRef_Column{Column: p.Name}}, nil
					}
				},
				RowSetColumns: func(p history.RowSetColumns) func() (*osmiav1.StepRef, error) {
					return func() (*osmiav1.StepRef, error) {
						if len(p.Names) == 0 {
							return nil, fmt.Errorf("the step_params entry %q has no columns", k)
						}
						seen := make(map[string]struct{}, len(p.Names))
						for pos, name := range p.Names {
							if name == "" {
								return nil, fmt.Errorf("the step_params entry %q has an empty column name at position %d", k, pos+1)
							}
							if _, dup := seen[name]; dup {
								return nil, fmt.Errorf("the step_params entry %q repeats column %q", k, name)
							}
							seen[name] = struct{}{}
						}
						return &osmiav1.StepRef{Step: ref.Step, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: p.Names}}}, nil
					}
				},
			})()
			if perr != nil {
				return nil, perr
			}
			stepParams[k] = pref
		}
		out.StepParams = stepParams
	}
	if a, ok := st.Assert.Get(); ok {
		protoBound := func(b history.CountBound) (*osmiav1.CountBound, error) {
			var op osmiav1.BoundOp
			switch b.Op {
			case history.AssertEq:
				op = osmiav1.BoundOp_BOUND_OP_EQ
			case history.AssertMin:
				op = osmiav1.BoundOp_BOUND_OP_MIN
			case history.AssertMax:
				op = osmiav1.BoundOp_BOUND_OP_MAX
			default:
				return nil, fmt.Errorf("an assert of a statement has the bound op %q", b.Op)
			}
			if b.Target == nil {
				return nil, fmt.Errorf("an assert of a statement has no target")
			}
			return b.Match(history.BoundTargetCases[func() (*osmiav1.CountBound, error)]{
				Count: func(t history.CountTarget) func() (*osmiav1.CountBound, error) {
					return func() (*osmiav1.CountBound, error) {
						return &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_Count{Count: t.N}}, nil
					}
				},
				Param: func(t history.ParamTarget) func() (*osmiav1.CountBound, error) {
					return func() (*osmiav1.CountBound, error) {
						if t.Name == "" {
							return nil, fmt.Errorf("an assert param target has an empty name")
						}
						return &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_Param{Param: t.Name}}, nil
					}
				},
				ParamLen: func(t history.ParamLenTarget) func() (*osmiav1.CountBound, error) {
					return func() (*osmiav1.CountBound, error) {
						if t.Name == "" {
							return nil, fmt.Errorf("an assert param_len target has an empty name")
						}
						return &osmiav1.CountBound{Op: op, Target: &osmiav1.CountBound_ParamLen{ParamLen: t.Name}}, nil
					}
				},
			})()
		}
		pa := &osmiav1.Assertion{}
		if mb, ok := a.Matched.Get(); ok {
			b, err := protoBound(mb)
			if err != nil {
				return nil, err
			}
			pa.Matched = b
		}
		if cb, ok := a.Changed.Get(); ok {
			b, err := protoBound(cb)
			if err != nil {
				return nil, err
			}
			pa.Changed = b
		}
		out.Assert = pa
	}
	return out, nil
}

// stepResultOf returns the result r of a statement of osmia.v1.
func stepResultOf(r *osmiav1.StepResult) (history.StepResult, error) {
	sr, err := resultOf(r.GetMatchedCount(), r.GetChangedCount(), r.GetRows().GetColumns(), r.GetRows().GetRows())
	if err != nil {
		return history.StepResult{}, err
	}
	sr.NextPageToken = r.GetNextPageToken()
	sr.PrevPageToken = r.GetPrevPageToken()
	for _, re := range r.GetRowErrors() {
		sr.RowErrors = append(sr.RowErrors, history.RowError{RowIndex: re.GetRowIndex(), Reason: re.GetReason(), Message: re.GetMessage(), Metadata: re.GetMetadata()})
	}
	sr.ReturnedRowIndices = r.GetReturnedRowIndices()
	return sr, nil
}

// resultOf returns the result of a statement of osmia.v1.
func resultOf(matched, changed uint64, cols []*osmiav1.Column, rows []*osmiav1.Row) (history.StepResult, error) {
	r := history.StepResult{MatchedCount: matched, ChangedCount: changed}
	for _, c := range cols {
		r.Columns = append(r.Columns, history.Column{Name: c.GetName(), Type: c.GetType()})
	}
	for _, row := range rows {
		vs := make([]history.Value, len(row.GetValues()))
		for i, v := range row.GetValues() {
			var err error
			if vs[i], err = sqlmodel.ValueOfProto(v); err != nil {
				return history.StepResult{}, err
			}
		}
		r.Rows = append(r.Rows, vs)
	}
	return r, nil
}
