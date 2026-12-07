package initbad // want package:"starts no goroutine"

var _ = seed()

func init() {
	go func() {}() // want `starts no goroutine`
}

func seed() int { return 1 }
