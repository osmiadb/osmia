package format

func bad(m map[string]int, c chan int) { // want bad:"ranges over no map"
	for range m { // want `ranges over no map`
	}
	select { // want `has no select`
	case <-c:
	default:
	}
}

func noAllow(c chan int) { // want noAllow:"has no select"
	//detcheck:allow forbidden inside format // want `is not allowed in github.com/osmiadb/osmia/internal/format`
	select { // want `has no select`
	case <-c:
	default:
	}
}
