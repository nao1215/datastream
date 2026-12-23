//// Cross-target mutable reference cell, internal to the library.
////
//// Almost every combinator in `datastream` is pure and needs no
//// shared state. The exceptions are `broadcast` and `unzip`, where two
//// or more consumer streams must share access to a single upstream and
//// per-consumer queues — and where pulling from one consumer must
//// observably advance the state seen by the others. Pure-functional
//// pull-state cannot express that observation across separate stream
//// values, so we route the shared bits through a tiny `Ref(a)`.
////
//// `Ref` is **not** part of the public API — `datastream` stays a
//// pull-based stream library, not a general-purpose mutable-state
//// library. The `@internal` annotation hides every export from the
//// generated docs, and `internal_modules` in `gleam.toml` prevents
//// downstream packages from importing this module directly.
////
//// On Erlang the cell is keyed off an `:erlang.unique_integer/1`
//// process-dictionary slot, which keeps the cost flat and confines
//// state to the calling process (no extra spawned processes,
//// no `:ets` tables, no atomics). Reading or writing it from any
//// other process panics. On JavaScript it is a one-field mutable
//// object. The slot lives until `delete` is called, so the owner must
//// delete it once the shared state is no longer needed.

/// A mutable cell holding a value of type `a`.
pub type Ref(a)

/// Allocate a new mutable cell holding `value`.
@external(erlang, "datastream_ref_ffi", "new_ref")
@external(javascript, "./ref_ffi.mjs", "new_ref")
@internal
pub fn new(value: a) -> Ref(a)

/// Read the current value of `ref`, or `Error(Nil)` once it has been
/// deleted.
@external(erlang, "datastream_ref_ffi", "get_ref")
@external(javascript, "./ref_ffi.mjs", "get_ref")
@internal
pub fn get(ref: Ref(a)) -> Result(a, Nil)

/// Overwrite `ref` with `value`.
@external(erlang, "datastream_ref_ffi", "set_ref")
@external(javascript, "./ref_ffi.mjs", "set_ref")
@internal
pub fn set(ref: Ref(a), value: a) -> Nil

/// Drop the value held by `ref`, releasing it. Later `get` calls return
/// `Error(Nil)`.
@external(erlang, "datastream_ref_ffi", "delete_ref")
@external(javascript, "./ref_ffi.mjs", "delete_ref")
@internal
pub fn delete(ref: Ref(a)) -> Nil
