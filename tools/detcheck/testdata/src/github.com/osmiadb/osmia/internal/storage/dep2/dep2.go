package dep2

func LeafMap(m map[string]int) int { // want LeafMap:"ranges over no map"
	sum := 0
	for _, v := range m { // want `ranges over no map`
		sum += v
	}
	return sum
}

func LeafClean(xs []int) int {
	sum := 0
	for _, v := range xs {
		sum += v
	}
	return sum
}
