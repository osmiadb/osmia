package plan

// NodeHandlers holds one handler for each production Node implementation, and
// Other handles any Node outside that set (such as test fakes).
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
	CompletedScan  func(Ctx, *CompletedScan) R
	SystemView     func(Ctx, *SystemView) R
	Join           func(Ctx, *Join) R
	Group          func(Ctx, *Group) R
	Distinct       func(Ctx, *Distinct) R
	Union          func(Ctx, *Union) R
	Unnest         func(Ctx, *Unnest) R
	WithScan       func(Ctx, *WithScan) R
	Other          func(Ctx, Node) R
}

// MatchNode runs the handler in h matching n, or h.Other when n is not one of
// the production Node types.
func MatchNode[Ctx, R any](n Node, ctx Ctx, h *NodeHandlers[Ctx, R]) R {
	switch x := n.(type) {
	case *OneRow:
		return h.OneRow(ctx, x)
	case *Filter:
		return h.Filter(ctx, x)
	case *Sort:
		return h.Sort(ctx, x)
	case *Limit:
		return h.Limit(ctx, x)
	case *Project:
		return h.Project(ctx, x)
	case *Materialize:
		return h.Materialize(ctx, x)
	case *Scan:
		return h.Scan(ctx, x)
	case *StreamScan:
		return h.StreamScan(ctx, x)
	case *DeadLetterScan:
		return h.DeadLetterScan(ctx, x)
	case *UnsettledScan:
		return h.UnsettledScan(ctx, x)
	case *CompletedScan:
		return h.CompletedScan(ctx, x)
	case *SystemView:
		return h.SystemView(ctx, x)
	case *Join:
		return h.Join(ctx, x)
	case *Group:
		return h.Group(ctx, x)
	case *Distinct:
		return h.Distinct(ctx, x)
	case *Union:
		return h.Union(ctx, x)
	case *Unnest:
		return h.Unnest(ctx, x)
	case *WithScan:
		return h.WithScan(ctx, x)
	}
	return h.Other(ctx, n)
}

// Walk visits each non-nil node reachable from roots once in pre-order,
// calling fn on each node. fn must be non-nil.
func Walk(fn func(Node), roots ...Node) {
	if fn == nil {
		panic("plan: Walk called with nil fn") // caller precondition: fn must be non-nil
	}
	walkNodes(fn, roots)
}

// Reachable returns the set of non-nil nodes reachable from roots.
func Reachable(roots ...Node) map[Node]bool {
	return walkNodes(nil, roots)
}

func walkNodes(fn func(Node), roots []Node) map[Node]bool {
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
