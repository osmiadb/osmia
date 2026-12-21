package wirepkg

import (
	"github.com/osmiadb/osmia/internal/storage/consumerpkg"
	"github.com/osmiadb/osmia/internal/storage/ifacepkg"
	"github.com/osmiadb/osmia/internal/storage/implpkg"
)

type holder struct {
	s ifacepkg.Store
}

func badWiring() ifacepkg.Store { // want badWiring:"binds .*implpkg.BadStore.Apply to deterministic interface method Apply"
	var s ifacepkg.Store = &implpkg.BadStore{} // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	s = &implpkg.BadStore{}                    // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	_ = s
	_ = ifacepkg.Store(&implpkg.BadStore{})    // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	ifacepkg.UseStore(&implpkg.BadStore{})     // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	_ = holder{s: &implpkg.BadStore{}}         // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	_ = []ifacepkg.Store{&implpkg.BadStore{}}  // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
	consumerpkg.RunExt(&implpkg.BadStore{})    // want `binds .*implpkg\.BadStore\.Step to deterministic interface method Step`
	ifacepkg.UseStore(&implpkg.BadWeakStore{}) // want `binds .*implpkg\.BadWeakStore\.Apply to deterministic interface method Apply`
	return &implpkg.BadStore{}                 // want `binds .*implpkg\.BadStore\.Apply to deterministic interface method Apply`
}

func goodWiring() ifacepkg.Store {
	var s ifacepkg.Store = &implpkg.GoodStore{}
	_ = s
	ifacepkg.UseStore(&implpkg.GoodStore{})
	consumerpkg.RunExt(&implpkg.GoodStore{})
	var r ifacepkg.Store = &implpkg.BadReadOnly{}
	_ = r
	return &implpkg.GoodStore{}
}
