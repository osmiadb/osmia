//go:build osmiatest

package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

type requestObserverKey struct{}

// WithRequestObserver returns ctx carrying fn, invoked with each constructed
// account.Request's Tag and TraceID.
func WithRequestObserver(ctx context.Context, fn func(opt.Val[ids.Tag], ids.TraceID)) context.Context {
	return context.WithValue(ctx, requestObserverKey{}, fn)
}

func observeRequest(ctx context.Context, req *account.Request) {
	if fn, ok := ctx.Value(requestObserverKey{}).(func(opt.Val[ids.Tag], ids.TraceID)); ok && fn != nil {
		fn(req.Tag, req.TraceID)
	}
}
