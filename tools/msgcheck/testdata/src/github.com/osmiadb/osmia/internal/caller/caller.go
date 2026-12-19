package caller

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func testSinks(ctx context.Context, h *halt.Halter, v types.Value, lit *syntax.Literal) {
	n := v.AsInt64()
	badErr := fmt.Errorf("defect on %d", n) // want `is not the data of a value`
	_ = dberr.Internal(badErr)              // want `is not the data of a value`

	wrappedErr := fmt.Errorf("outer: %w", badErr) // want `is not the data of a value`
	_ = dberr.Internal(wrappedErr)                // want `is not the data of a value`

	joinedErr := errors.Join(errors.New("ok"), badErr) // want `is not the data of a value`
	_ = dberr.Internal(joinedErr)                      // want `is not the data of a value`

	_, parseErr := strconv.ParseInt(lit.Text.Raw(), 10, 64)
	_ = dberr.Internal(parseErr) // want `is not the data of a value`

	safeErr := fmt.Errorf("len %d", len(v.AsString()))
	_ = dberr.Internal(safeErr)

	// diskerr sinks including Defect and Outside
	_ = diskerr.Corrupted(badErr)   // want `is not the data of a value`
	_ = diskerr.WriteFailed(badErr) // want `is not the data of a value`
	_ = diskerr.Defect(badErr)      // want `is not the data of a value`
	_ = diskerr.Outside(badErr)     // want `is not the data of a value`
	_ = diskerr.Corrupted(safeErr)
	_ = diskerr.WriteFailed(safeErr)
	_ = diskerr.Defect(safeErr)
	_ = diskerr.Outside(safeErr)

	// halt sinks
	_ = h.Stop(ctx, badErr) // want `is not the data of a value`
	_ = halt.Record(badErr) // want `is not the data of a value`
	_ = h.Stop(ctx, safeErr)
	_ = halt.Record(safeErr)
}
