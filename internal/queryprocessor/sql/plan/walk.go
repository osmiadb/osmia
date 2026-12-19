package plan

// NodeHandlers holds one handler for each production Node implementation.
//
//exhaustruct:enforce
type NodeHandlers[Ctx, R any] struct {
	OneRow         func(Ctx, *OneRow) R
	Filter         func(Ctx, *Filter) R
	Sort           func(Ctx, *Sort) R
	Limit          func(Ctx, *Limit) R
	Project        func(Ctx, *Project) R
	Materialize    func(Ctx, *Materialize) R
	Scan           func(Ctx, *Scan) R
	StreamScan     func(Ctx, *StreamScan) R
	DeadLetterScan func(Ctx, *DeadLetterScan) R
	UnsettledScan  func(Ctx, *UnsettledScan) R
	SystemView     func(Ctx, *SystemView) R
	Join           func(Ctx, *Join) R
	Group          func(Ctx, *Group) R
	Distinct       func(Ctx, *Distinct) R
	Union          func(Ctx, *Union) R
	Unnest         func(Ctx, *Unnest) R
	WithScan       func(Ctx, *WithScan) R
}

// MatchNode runs the handler in h matching n and reports whether n is a
// production Node handled by h.
func MatchNode[Ctx, R any](n Node, ctx Ctx, h *NodeHandlers[Ctx, R]) (R, bool) {
	switch x := n.(type) {
	case *OneRow:
		return h.OneRow(ctx, x), true
	case *Filter:
		return h.Filter(ctx, x), true
	case *Sort:
		return h.Sort(ctx, x), true
	case *Limit:
		return h.Limit(ctx, x), true
	case *Project:
		return h.Project(ctx, x), true
	case *Materialize:
		return h.Materialize(ctx, x), true
	case *Scan:
		return h.Scan(ctx, x), true
	case *StreamScan:
		return h.StreamScan(ctx, x), true
	case *DeadLetterScan:
		return h.DeadLetterScan(ctx, x), true
	case *UnsettledScan:
		return h.UnsettledScan(ctx, x), true
	case *SystemView:
		return h.SystemView(ctx, x), true
	case *Join:
		return h.Join(ctx, x), true
	case *Group:
		return h.Group(ctx, x), true
	case *Distinct:
		return h.Distinct(ctx, x), true
	case *Union:
		return h.Union(ctx, x), true
	case *Unnest:
		return h.Unnest(ctx, x), true
	case *WithScan:
		return h.WithScan(ctx, x), true
	}
	var zero R
	return zero, false
}

// Walk visits each non-nil node reachable from roots once in pre-order,
// calling fn on each node when fn is non-nil. It returns the set of visited
// nodes.
func Walk(fn func(Node), roots ...Node) map[Node]bool {
	seen := map[Node]bool{}
	var visit func(Node)
	visit = func(n Node) {
		if n == nil || seen[n] {
			return
		}
		seen[n] = true
		if fn != nil {
			fn(n)
		}
		for _, in := range n.Inputs() {
			visit(in)
		}
	}
	for _, root := range roots {
		visit(root)
	}
	return seen
}
