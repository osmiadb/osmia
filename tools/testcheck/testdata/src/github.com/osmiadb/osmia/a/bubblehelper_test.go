package a

import (
	"testing"
	"testing/synctest"
	"time"
)

// startInBubble runs only in a bubble, so its goroutine and its wait are in
// the bubble.
func startInBubble() {
	go func() {}()
	time.Sleep(time.Millisecond)
	nestedInBubble()
	go nestedInBubble()
}

// nestedInBubble runs only from startInBubble.
func nestedInBubble() { go func() {}() }

// bubbleBody is the body of a bubble.
func bubbleBody(t *testing.T) { go func() {}() }

// countdown calls itself, and only a bubble calls it first.
func countdown(n int) {
	if n > 0 {
		countdown(n - 1)
	}
	go func() {}()
}

// runner has a method that a bubble calls by its name, and an interface
// calls outside a bubble with no use of its name.
type runner struct{}

func (runner) start() {
	go func() {}() // want `starts no goroutine`
}

type starter interface{ start() }

// makeBody runs before the bubble starts, to make the function that it
// runs.
func makeBody() func(*testing.T) {
	go func() {}() // want `starts no goroutine`
	return func(*testing.T) {}
}

// setupT runs before the bubble starts, to make its first argument.
func setupT(t *testing.T) *testing.T {
	go func() {}() // want `starts no goroutine`
	return t
}

// startOutside runs in a bubble and outside one.
func startOutside() {
	go func() {}() // want `starts no goroutine`
}

// asValue is taken as a value outside a bubble.
func asValue() {
	go func() {}() // want `starts no goroutine`
}

// unused runs nowhere.
func unused() {
	go func() {}() // want `starts no goroutine`
}

// pingA and pingB call each other, and no bubble calls them.
func pingA() {
	pingB()
	go func() {}() // want `starts no goroutine`
}

func pingB() { pingA() }

// StartExported can run in another package, outside a bubble.
func StartExported() {
	go func() {}() // want `starts no goroutine`
}

// withStaleAllow needs no comment, because it runs only in a bubble.
func withStaleAllow() {
	//testcheck:allow each caller runs in a bubble of testing/synctest // want `may stand only in the fault helpers`
	go func() {}()
}

func TestHelpersThatRunOnlyInABubble(t *testing.T) {
	run := asValue
	synctest.Test(t, func(t *testing.T) {
		startInBubble()
		startOutside()
		countdown(1)
		runner{}.start()
		StartExported()
		withStaleAllow()
		run()
	})
	synctest.Test(t, bubbleBody)
	startOutside()
	var s starter = runner{}
	s.start()
	synctest.Test(t, makeBody())
	synctest.Test(t, func(d time.Duration) func(*testing.T) {
		time.Sleep(d) // want `waits on no real time`
		return func(*testing.T) {}
	}(time.Second))
	synctest.Test(setupT(t), func(*testing.T) {})
}
