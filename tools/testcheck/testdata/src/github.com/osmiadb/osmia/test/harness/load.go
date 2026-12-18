package harness

// load is in a file of test/harness that is no fault helper.
func load() {
	//testcheck:allow the load runs beside the test // want `may stand only in the fault helpers of test/harness .*, and not in test/harness/load.go`
	go func() {}() // want `starts no goroutine`
}
