package commitrequest

import "context"

type waitHookKey struct{}

// WithWaitHook returns ctx carrying fn to run immediately before a blocking
// wait during counter allocation or reading. Passing nil clears any inherited
// hook.
func WithWaitHook(ctx context.Context, fn func()) context.Context {
	return context.WithValue(ctx, waitHookKey{}, fn)
}

// RunWaitHook invokes the wait hook attached to ctx, if any.
func RunWaitHook(ctx context.Context) {
	if fn, ok := ctx.Value(waitHookKey{}).(func()); ok && fn != nil {
		fn()
	}
}
