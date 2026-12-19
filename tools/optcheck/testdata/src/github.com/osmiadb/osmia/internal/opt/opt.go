package opt

type Val[T any] struct {
	val T
	ok  bool
}

func Some[T any](v T) Val[T] { return Val[T]{val: v, ok: true} }

func None[T any]() Val[T] { return Val[T]{} }
