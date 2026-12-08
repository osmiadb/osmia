package consumerpkg

import "github.com/osmiadb/osmia/internal/storage/ifacepkg"

func RunExt(s ifacepkg.ExtStore) { // want RunExt:"requires deterministic param 0:Step"
	s.Step()
}
