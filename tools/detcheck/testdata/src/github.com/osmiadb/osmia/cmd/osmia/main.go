package main

func main() {
	go func() {}() // want `a go statement starts a goroutine outside internal/background`
}
