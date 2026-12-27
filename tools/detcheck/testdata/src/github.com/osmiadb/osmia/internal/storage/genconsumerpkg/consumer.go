// Package genconsumerpkg invokes a method of a generic interface of another
// package on a parameter.
package genconsumerpkg

import "github.com/osmiadb/osmia/internal/storage/genifacepkg"

func Drain(s genifacepkg.Sink[string]) { // want Drain:"requires deterministic param 0:Put"
	s.Put("")
}
