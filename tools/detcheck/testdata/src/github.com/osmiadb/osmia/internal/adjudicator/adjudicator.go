// Package adjudicator is tracked for transitive facts only: detcheck reports
// no rule locally and rejects //detcheck:allow.
package adjudicator

import (
	crand "crypto/rand"
	"io"
	mrand "math/rand/v2"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"
)

func leaderOps(ch, done chan struct{}, m map[string]int, msg proto.Message, sm *sync.Map, rv reflect.Value) { // want leaderOps:"has no select"
	//detcheck:allow disallowed in adjudicator // want `is not allowed in github.com/osmiadb/osmia/internal/adjudicator`
	select {
	case <-ch:
	case <-done:
	}
	var b [8]byte
	//detcheck:allow disallowed in adjudicator // want `is not allowed in github.com/osmiadb/osmia/internal/adjudicator`
	_, _ = crand.Read(b[:])
	//detcheck:allow disallowed in adjudicator // want `is not allowed in github.com/osmiadb/osmia/internal/adjudicator`
	_, _ = io.ReadFull(crand.Reader, b[:])
	_ = mrand.Int()
	for range m {
	}
	_, _ = proto.Marshal(msg)
	sm.Range(func(any, any) bool { return true })
	_ = rv.MapRange()
}

func probe(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
