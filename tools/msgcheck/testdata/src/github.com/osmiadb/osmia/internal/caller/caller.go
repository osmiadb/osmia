package caller

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/helper"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func localConstHelper(msg string) error { // want localConstHelper:"p0:constMsg safeCause"
	return dberr.New(1, msg)
}

func sccA(msg string, depth int) error { // want sccA:"p0:constMsg safeCause"
	if depth > 0 {
		return sccB(msg, depth-1)
	}
	return localConstHelper(msg)
}

func sccB(msg string, depth int) error { // want sccB:"p0:constMsg safeCause"
	return sccA(msg, depth)
}

func escapedHelper(msg string) error { // want escapedHelper:"p0:constMsg safeCause"
	return dberr.New(1, msg) // want `the message of an error or a log line is a constant`
}

func testSinksAndCrossPkg(ctx context.Context, h *halt.Halter, v types.Value, lit *syntax.Literal, name string) { // want testSinksAndCrossPkg:"p4:constMsg"
	// Variable-indirected dberr.Internal
	n := v.AsInt64()
	badErr := fmt.Errorf("defect on %d", n)
	_ = dberr.Internal(badErr) // want `is not the data of a value`

	wrappedErr := fmt.Errorf("outer: %w", badErr)
	_ = dberr.Internal(wrappedErr) // want `is not the data of a value`

	joinedErr := errors.Join(errors.New("ok"), badErr)
	_ = dberr.Internal(joinedErr) // want `is not the data of a value`

	_, parseErr := strconv.ParseInt(lit.Text, 10, 64)
	_ = dberr.Internal(parseErr) // want `is not the data of a value`

	safeErr := fmt.Errorf("len %d", len(v.AsString()))
	_ = dberr.Internal(safeErr)

	// diskerr sinks (inline and variable-indirected)
	_ = diskerr.Corrupted(fmt.Errorf("corrupt %d", n)) // want `is not the data of a value`
	_ = diskerr.Corrupted(badErr)                      // want `is not the data of a value`
	_ = diskerr.WriteFailed(badErr)                    // want `is not the data of a value`
	_ = diskerr.Corrupted(safeErr)
	_ = diskerr.WriteFailed(safeErr)
	_ = diskerr.Defect(badErr) // want `is not the data of a value`
	_ = diskerr.Defect(safeErr)

	// halt sinks
	_ = h.Stop(ctx, badErr) // want `is not the data of a value`
	_ = halt.Record(badErr) // want `is not the data of a value`
	_ = h.Stop(ctx, safeErr)
	_ = halt.Record(safeErr)

	// Intra-package helper & SCC propagation
	_ = localConstHelper("constant ok")
	_ = localConstHelper(name) // want `the message of an error or a log line is a constant`
	_ = sccA("constant scc ok", 2)
	_ = sccB(name, 1) // want `the message of an error or a log line is a constant`

	// Function value escape: local escapedHelper reported at definition;
	// cross-package helper.WrapConst reported at function-value site.
	_ = escapedHelper
	_ = helper.WrapConst // want `cannot be used as a function value`

	// Cross-package funcSummaryFact checks
	_ = helper.WrapConst("cross-pkg constant")
	_ = helper.WrapConst(name) // want `the message of an error or a log line is a constant`
	_ = helper.LogCount(int64(len(v.AsString())))
	_ = helper.LogCount(n) // want `is not the data of a value`
	_ = helper.FailInternal(safeErr)
	_ = helper.FailInternal(badErr) // want `is not the data of a value`

	// Cross-package return taint and ReturnSafeCause
	fromBad := helper.MakeBadErr(n)
	_ = dberr.Internal(fromBad) // want `is not the data of a value`

	fromBadCleanArg := helper.MakeBadErr(int64(len(v.AsString())))
	_ = dberr.Internal(fromBadCleanArg)

	fromSafe := helper.MakeSafeErr(v)
	_ = dberr.Internal(fromSafe)
}

func testWide(v types.Value) { // want testWide:"p0:safeCause"
	n := v.AsInt64()
	_ = helper.Wide(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, n, 0, 0, 0, 0) // want `is not the data of a value`
	_ = helper.Wide(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0)
	_ = dberr.Internal(helper.Wide(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, n, 0, 0, 0)) // want `is not the data of a value`
	_ = dberr.Internal(helper.Wide(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0))
	_ = helper.Wide(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, n, 0, 0) // want `is not the data of a value`
}
