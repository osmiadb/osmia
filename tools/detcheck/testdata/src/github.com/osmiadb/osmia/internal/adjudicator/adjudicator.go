package adjudicator

import (
	crand "crypto/rand"
	"io"
	mrand "math/rand/v2"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"
)

func allowedLeaderOps(ch, done chan struct{}) {
	//detcheck:allow serializes callers entering the adjudicator
	select {
	case <-ch:
	case <-done:
	}
	var b [8]byte
	//detcheck:allow leader UUIDv7 and token randomness
	_, _ = crand.Read(b[:])
	//detcheck:allow leader UUIDv7 and token randomness
	_, _ = io.ReadFull(crand.Reader, b[:])
}

func forbiddenLeaderOps(m map[string]int, msg proto.Message, sm *sync.Map, rv reflect.Value) { // want forbiddenLeaderOps:"calls no crypto/rand.Read"
	var b [8]byte
	_, _ = crand.Read(b[:])                // want `calls no crypto/rand.Read`
	_, _ = io.ReadFull(crand.Reader, b[:]) // want `uses no crypto/rand.Reader`
	//detcheck:allow math/rand cannot be silenced // want `allows nothing here`
	_ = mrand.Int() // want `calls no math/rand/v2.Int`
	//detcheck:allow maps cannot be silenced // want `allows nothing here`
	for range m { // want `ranges over no map`
	}
	_, _ = proto.Marshal(msg)                     // want `calls no proto.Marshal`
	sm.Range(func(any, any) bool { return true }) // want `calls no sync.Map.Range`
	_ = rv.MapRange()                             // want `calls no reflect.Value.MapRange`
}

func probe(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func staleProbeAllowance(ch chan struct{}) {
	//detcheck:allow a probe needs no allowance // want `allows nothing here`
	select {
	case ch <- struct{}{}:
	default:
	}
}

func twoCases(ch, done chan struct{}) { // want twoCases:"has no select"
	select { // want `has no select`
	case <-ch:
	case <-done:
	default:
	}
}

func blocks(ch chan struct{}) { // want blocks:"has no select"
	select { // want `has no select`
	case <-ch:
	}
}
