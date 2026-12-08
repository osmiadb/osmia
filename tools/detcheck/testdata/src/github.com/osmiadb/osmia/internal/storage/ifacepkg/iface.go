package ifacepkg

type Store interface {
	Apply() // want Apply:"required deterministic by"
	Read()
}

type ExtStore interface {
	Step()
}

func UseStore(s Store) {
	s.Apply()
}
