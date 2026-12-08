package adjudicator

import (
	crand "crypto/rand"
	mrand "math/rand/v2"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"
)

func allowedLeaderOps(ch chan struct{}) {
	//detcheck:allow serializes callers entering the adjudicator
	select {
	case <-ch:
	default:
	}
	var b [8]byte
	//detcheck:allow leader UUIDv7 and token randomness
	_, _ = crand.Read(b[:])
}

func forbiddenLeaderOps(m map[string]int, msg proto.Message, sm *sync.Map, rv reflect.Value) { // want forbiddenLeaderOps:"calls no crypto/rand.Read"
	var b [8]byte
	_, _ = crand.Read(b[:]) // want `calls no crypto/rand.Read`
	//detcheck:allow math/rand cannot be silenced // want `allows nothing here`
	_ = mrand.Int() // want `calls no math/rand/v2.Int`
	//detcheck:allow maps cannot be silenced // want `allows nothing here`
	for range m { // want `ranges over no map`
	}
	_, _ = proto.Marshal(msg)                      // want `calls no proto.Marshal`
	sm.Range(func(any, any) bool { return true })  // want `calls no sync.Map.Range`
	_ = rv.MapRange()                              // want `calls no reflect.Value.MapRange`
}
