package mid

import (
	"github.com/osmiadb/osmia/ext"
	"github.com/osmiadb/osmia/internal/opt"
)

type Box[T any] struct{ V opt.Val[T] }

func Wrap[T any](v T) opt.Val[T] { return opt.Some(v) }

func WrapInExt[T any](v T) ext.Wrap[opt.Val[T]] { return ext.Wrap[opt.Val[T]]{V: opt.Some(v)} }
