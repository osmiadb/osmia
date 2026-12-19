package trans

import (
	"github.com/osmiadb/osmia/ext"
	"github.com/osmiadb/osmia/mid"
)

var (
	_ mid.Box[*int]           // want "uses a pointer type"
	_ ext.Wrap[mid.Box[*int]] // want "uses a pointer type" "uses a pointer type"
	_ ext.Plain
)

func calls(p *int) {
	_ = mid.Wrap(p)      // want "uses a pointer type"
	_ = mid.Wrap[*int]   // want "uses a pointer type"
	_ = mid.WrapInExt(p) // want "uses a pointer type"
	_ = mid.Wrap(1)
	_ = mid.WrapInExt(1)
}
