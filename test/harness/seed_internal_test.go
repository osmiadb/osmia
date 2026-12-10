package harness

import "flag"

// SeedFlag is the flag -seed of the test binary, which the tests of this
// package and of the package harness_test read.
var SeedFlag = flag.String("seed", "", `the seed: empty uses each test's default (the fixed seeds for the short run, the first fixed seed for runs with a defect switch, and a new seed for the completion run), "new" draws one new seed, and a decimal integer runs that seed`)

// SeedNew is the value of the flag -seed that draws one new seed.
const SeedNew = "new"

// ResolveDefectSeed returns the seed of a run with a defect switch for
// flagVal: the first fixed seed by default, a fresh seed from newSeed for
// SeedNew, or the parsed decimal seed.
func ResolveDefectSeed(flagVal string, newSeed func() Seed) (Seed, error) {
	switch flagVal {
	case "":
		return FixedSeeds()[0], nil
	case SeedNew:
		return newSeed(), nil
	default:
		return ParseSeed(flagVal)
	}
}
