package dep2

import "encoding/json/v2"

func LeafMap(m map[string]int) int { // want LeafMap:"ranges over no map"
	sum := 0
	for _, v := range m { // want `ranges over no map`
		sum += v
	}
	return sum
}

func LeafJSON(m map[string]int) []byte { // want LeafJSON:`calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	b, _ := json.Marshal(m) // want `calls encoding/json/v2\.Marshal only with json\.Deterministic\(true\)`
	return b
}

func LeafClean(xs []int) int {
	sum := 0
	for _, v := range xs {
		sum += v
	}
	return sum
}
