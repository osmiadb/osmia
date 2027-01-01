// Package kvstage holds Step, PreloadGather, Loads, Cache, and Stage for
// deterministic, staged reads and writes over a kvcache.Cache.
//
// # Control flow
//
// A Step[T] holds one of three outcomes: a ready value, a preload miss, or a
// fault error. The zero value of Step[T] is a preload miss so an uninitialized
// Step never presents a ready value. Fault panics on a nil error so a fault
// cannot masquerade as a preload miss. Abort carries a non-ready outcome and
// converts across result types via Into without allocating.
//
// PreloadGather accumulates preload misses across independent reads so every
// missing key or range is requested in one preload round, while preserving the
// first fault so a fault is never masked by a later miss.
//
// # Preload and cache
//
// Cache wraps a kvcache.Cache under a mutex and keeps the freshness invariant
// of kvcache across concurrent Preload calls and ApplyCommit calls. Preload
// fetches every missing item of a Loads from a single ReadState snapshot per
// round and retries only items invalidated by a concurrent commit. Window
// wants separate need (minimum cached count) from fill (lookahead scan limit),
// and strict windows insert through kvcache.Cache.PutWindowAt so tail appends
// replay without reloading the prefix.
//
// # Domain extensions
//
// DomainExtension lets commit-point domains outside internal/adjudicator run
// validation, initial preload hinting, and deterministic staged decisions
// against the Adjudicator's shared Cache and Stage without creating package
// cycles.
//
// # Staged writes
//
// Stage provides a run's KV view over Cache and Loads. Its staged key map
// (diff), truncated ranges, and conflict write ranges remain unexported so no
// caller can mutate them directly. In diff, a deletion stores opt.None[[]byte]
// while a put of a zero-byte value stores opt.Some(nil), keeping absent keys,
// deleted keys, and empty values distinct. A fresh put that is later deleted in
// the same Stage is dropped from diff; a key deleted in the Stage is never
// fresh on a subsequent put.
package kvstage
