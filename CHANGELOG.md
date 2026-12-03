# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.24.0] - 2026-12-04

### Added

- `step` pulls one element and returns `Next(element, rest)`, or `Done`. `rest` continues after the pulled element, so a stream can be read one element at a time, for example one element of an infinite stream per round of a `fold`. (#269)

### Performance

- `drop` returns the upstream's continuation once the prefix is skipped. Each nested `drop` used to add a layer that every later element passed through, so `first` followed by `drop(_, 1)` in a loop took cubic time.

## [0.23.0] - 2026-11-23

### Changed

- On Erlang, `split` matched a nonempty delimiter only against whole grapheme clusters, so `"\r"` did not match inside CRLF and `"e"` did not match before a combining mark, unless a chunk boundary fell there. It now matches code points on both targets, independent of chunk boundaries. Erlang callers that split CRLF text on `"\r"` now get pieces that start with `"\n"`, as on JavaScript.

### Fixed

- Close resources when a callback raises during a terminal operation. A raise in `map`, a terminal callback, or a resource's own `next` used to leave the resource open or close it at a stale state, and a resource opened during the raising pull was never closed. Each resource now closes once at its latest state, newest first, before the exception continues. Exceptions from `close` during that cleanup are discarded so the original exception is reported.
- A raising consumer of `broadcast`, `broadcast_bounded`, or `unzip` releases its queue, so the other consumers keep reading and a bounded broadcast no longer reports `QueueLimitExceeded` for the abandoned consumer. If the shared upstream raises, it is closed, and each other consumer raises after reading its queued values instead of ending as if the upstream had finished.
- On Erlang, a raise in the consumer stops the workers started by `merge`, `race`, `timeout`, the time operators, `map_ordered`, `map_unordered`, and `each_unordered`, and closes their sources. They used to keep running until the consumer process exited. A source that raises inside a worker is closed before the worker exits.
- On JavaScript, a callback that raises during an async iterator's `next()` closes the resources the iterator opened, including one opened by that pull. `return()` and `throw()` report a raising `close` through their promise instead of throwing synchronously, and `throw(error)` always rejects with `error`.
- `split(on: "")` no longer resegments the whole unfinished grapheme for each chunk. A grapheme of 30,000 code points delivered one code point per chunk took about 40 seconds on Erlang; it now takes linear time.

### Documentation

- Document the cleanup contract for raising callbacks in the module, `resource`, `timeout`, `to_async_iterable`, the README, and the JavaScript guide, and remove the best-effort caveats. Document that `split` matches delimiters by code points.
- Rewrite the dataprep example for dataprep 0.27, whose API is the single `dataprep` module.

## [0.22.0] - 2026-11-22

### Changed

- Breaking: consolidate the public API into `datastream`. Remove the `source`, `stream`, `fold`, `sink`, `chunk`, `text`, `binary`, `erlang/*`, and `javascript/async` modules. Erlang-only operations and the JavaScript adapter keep their target restrictions.
- Breaking: replace `Chunk(a)` with `List(a)` in `chunks_of`, `group_adjacent`, and `window_time`; remove the Chunk constructors, conversions, and list-operation wrappers.
- Breaking: use one Result-returning entry point for operations with fallible arguments. Remove the corresponding `_with` and `_checked` variants. Parallel map/each require explicit worker and buffer limits, `merge` requires a buffer limit, and `length_prefixed` requires an explicit frame-size limit. Merge `StreamArgError`, `BinaryArgError`, and `ParArgError` into `ArgumentError`.
- Breaking: return `Result(a, Nil)` from `first`, `last`, `reduce`, and `find`. Make `filter_map` accept a Result-returning callback. Rename `map_accum` to `map_with_state`, `dedupe_adjacent` to `deduplicate_adjacent`, and resource failures to `OpenFailed(reason:)` and `ReadFailed(reason:)`.
- Breaking: remove `from_result` in favor of `once`, and `bridge_subject_stream` in favor of `to_list` followed by `from_list` for finite input. Remove `take_checked` and `drop_checked`; the remaining operations continue to treat negative counts as zero. Remove public target markers and parallel default constants.
- Breaking: remove `each_ordered` and its variants, which ran side effects concurrently without guaranteeing their order. Use `map_ordered` followed by sequential `each` for effects that must follow input order, or `each_unordered` for concurrent effects.
- Breaking: make `bytes`, `fixed_size`, and `delimited` yield Result elements. Rename the `IncompleteFrame` error type to `BinaryError` and add `UnalignedChunk`. Binary parsers reject a whole non-byte-aligned chunk, close the latest upstream continuation, and end after one error.
- Breaking: represent `BinaryError.IncompleteFrame.expected` and `FrameTooLarge.claimed` as `#(high_32_bits, low_32_bits)` so eight-byte lengths remain exact on JavaScript. `got` and `max` remain `Int` byte counts.
- Breaking: make `broadcast_bounded` return a construction Result and consumers with Result elements. On overflow, discard queued values, close the upstream, and report `QueueLimitExceeded` once to each active consumer. It no longer panics on overflow.
- Breaking: validate timer durations, rate counts, frame-size limits, and binary delimiters at construction. Rename `rate_limit` labels to `up_to` and `every`. Timed operations return Result values; `timeout` permits zero for an immediate poll.

```gleam
// Before
source.from_list([1, 2, 3])
|> stream.map(with: fn(x) { x * 2 })
|> fold.to_list

// After: import datastream
datastream.from_list([1, 2, 3])
|> datastream.map(with: fn(x) { x * 2 })
|> datastream.to_list
```

### Fixed

- Close the remaining interruption signal when the main stream finishes, using the signal's latest state without closing the completed main stream again.
- Preserve broadcast cancellations made inside source callbacks and finish overflow cleanup before error notification. A nested read with no queued value cancels that consumer while the upstream is busy.
- Traverse large broadcast consumer lists without growing the JavaScript stack, and discard empty chunks from delimiter carry buffers.
- Compare eight-byte declared lengths with the frame-size limit exactly, before consuming payload chunks, and preserve the full length in errors.
- Keep `sample` and `window_time` elements in the window where their upstream pull returned when downstream consumption pauses.
- Close the latest continuation when a JavaScript iterator is returned from inside a source callback. Reject a nested `next()` with a `TypeError` promise without repeating the upstream pull or stopping the outer call.

### Documentation

- Rewrite the README and public API comments around consumption, resource cleanup, and typed failures. Correct the descriptions of synchronous buffering, shared consumers, Subject ownership, descending ranges, UTF-8 error recovery, and memory used by unfinished text or binary records.
- Move release verification instructions from the README to CONTRIBUTING.md. Add the JavaScript adapter page to HexDocs. Cleanup after a user callback raises remains best-effort; ordinary completion and typed-error handling retain their documented cleanup contract.

## [0.21.0] - 2026-11-22

### Changed

- `erlang/par.map_*`, `each_*`, `merge`, `race`, the `erlang/time` combinators and `erlang/source.timeout` now re-raise a panic from the mapped function or an upstream in the process that runs the stream, after closing the upstreams and stopping the other workers. They used to end the stream early without saying so, or wait forever. `timeout` now reports an upstream panic as a panic, not as `Error(Nil)`.
- `binary.length_prefixed` ends the stream after `FrameTooLarge` and closes the upstream, because the framing cannot be recovered. It used to read the rest of the oversized payload as new frames.
- `binary.delimited(on: <<>>)` panics. It used to emit empty frames forever.
- `erlang/par.merge`, `race`, the `erlang/time` combinators and `timeout` start their workers on the first pull, so building a stream runs nothing and a stream can be run more than once. `race` keeps pulling the winner inside its worker.
- `stream.broadcast` and `stream.unzip` consumers pulled from another process than the one that built them panic with a message that says so. They used to yield `Error(Nil)` or crash the worker.

### Fixed

- `stream.buffer` no longer pulls or closes an upstream again after it returned `Done`.
- `stream.flat_map`, `stream.group_adjacent`, `text.lines` and `binary.length_prefixed` no longer overflow the JavaScript stack on long inputs.
- `text.lines` is linear on JavaScript; a 400 KB chunk took 36 seconds.
- `binary.fixed_size`, `length_prefixed`, `delimited`, `text.split` and `text.utf8_decode` build frames in linear time when data arrives in many small chunks.
- `stream.broadcast`, `broadcast_bounded`, `unzip` and `stream.buffer` keep their queues in linear time, and `broadcast` and `unzip` free their state once every consumer is done.
- `erlang/par.map_*` no longer take the caller's own `DOWN` messages, no longer hang when one worker crashes next to a fast result, and no longer leave results from an earlier run in the mailbox.
- `erlang/par.map_*` and `each_*` stop their running workers when the process running the stream exits.
- `erlang/source.timeout` pulls every element in one worker, so resources owned by that process survive between elements, and closes the upstream when the deadline passes.
- The `erlang/time` combinators send one element per request instead of filling the caller's mailbox.
- `datastream/erlang/internal/pump` is no longer published as a documented module.
- The documentation now says that a negative count in `take` and `drop` is treated as 0.

## [0.20.0] - 2026-11-19

### Added

- GitHub Releases now attach the package tarball, `checksums.txt`, its cosign signature (`checksums.txt.sigstore.json`) and build provenance (`.intoto.jsonl`). See "Verifying releases" in the README.

### Fixed

- `text.split(over: s, on: "")` no longer splits a grapheme cluster that spans a chunk boundary. A combining mark, the `\n` of `\r\n`, the second half of a flag or the rest of an emoji sequence that arrived in the next chunk used to be emitted as a separate element; the result now matches `string.to_graphemes` of the whole input wherever the chunks are cut.
- `text.utf8_decode` and `text.utf8_decode_lossy` no longer lose valid text next to an encoded surrogate (`0xED 0xA0..0xBF`), an overlong 3- or 4-byte sequence (`0xE0 0x80..0x9F`, `0xF0 0x80..0x8F`) or a code point above U+10FFFF (`0xF4 0x90..`). Such a sequence passed the structural check, and the whole buffered run around it, valid text included, became a single `Error(Nil)` (the lossy variant dropped it silently). Each byte of the invalid sequence is now one `Error(Nil)` and the text on both sides is decoded. The `utf8_decode` documentation now also says that a run of valid bytes is emitted as one `Ok`, as the implementation and tests always did.

## [0.19.0] - 2026-09-10

### Changed

- The minimum Gleam version is now 1.14.0 (was 1.15.0). 1.14.0 builds and tests the package unchanged on both targets, and `gleam_stdlib` 1.0 already requires it. CI tests that floor alongside the latest Gleam 1.x.
- `binary.length_prefixed` reads an 8-byte length prefix as two 32-bit halves. The result on Erlang is unchanged; on JavaScript this removes the compiler's truncation warning for a 64-bit integer segment.

## [0.18.0] - 2026-05-20

### Changed

- `datastream/stream`: `stream.broadcast(over: s, into: n)` and `stream.broadcast_bounded(over: s, into: n, max_queue: _)` now treat a non-positive `n` as "no consumers" — the upstream is closed immediately and the function returns the empty list — instead of panicking with `n must be >= 1`. The lenient policy matches the matching change to `stream.take` / `stream.drop` and follows the same `gleam/list.take` convention. `broadcast_bounded`'s `max_queue` validation is unchanged (a non-positive buffer capacity has no meaningful interpretation) and still panics on `max_queue < 1`. (#225)
- `datastream/stream`: `stream.take(over: s, up_to: n)` and `stream.drop(over: s, up_to: n)` now treat a negative `n` as `0` instead of panicking with `count must be >= 0`. The lenient convention matches `gleam/list.take` and `gleam/list.drop`, so callers can hand the result of an arithmetic clamp directly to `take` / `drop` without first guarding against an off-by-one underflow. Callers that want the previous "reject and surface the bad value" behaviour can still reach for `take_checked` / `drop_checked`, which return `Error(NegativeCount(function: _, given: n))`. (#224)

## [0.17.0] - 2026-05-16

### Documentation

- `datastream/sink`: module doc-comment now opens with a "Choosing a sink" table that lists every typed-terminal sink (`to_string`, `to_string_tree`, `to_string_join`, `to_string_tree_join`, `println`, `to_bit_array`, `sum_int`, `product_int`, `sum_float`, `collect_result`, `partition_result`) alongside the stream element type each one consumes and, where relevant, the adapter to pipe through (notably `text.utf8_encode/1` for `Stream(String)` → `Stream(BitArray)`). The polymorphic sinks (`to_list`, `count`, `first`, `last`, `fold`, `reduce`, `drain`, `all`, `any`, `find`, `each`, `try_each`, `partition_map`) are called out together so callers know they never need an adapter. Includes a runnable example for the bytes-out-from-strings case raised in the issue. (#221)

## [0.16.0] - 2026-05-11

### Changed

- **BREAKING**: Stream operators that accept a stream as their
  primary input now use the unified `over:` label, replacing the
  previous mix of `from:` and `in:`. Affected functions:
  `stream.take`, `stream.drop`, `stream.take_checked`,
  `stream.drop_checked`, `stream.take_while`, `stream.drop_while`,
  `stream.interrupt_when`, `fold.find`, and `sink.find` (which
  re-exports `fold.find`). The previous labels were inconsistent
  across the API — `take(from:, up_to:)`, `take_while(in:, satisfying:)`,
  `filter(over:, keeping:)`, `chunks_of(over:, into:)`, etc. — which
  forced callers to remember 5 different conventions for the
  "container" argument. Unifying on `over:` matches the majority of
  combinators and the shape used by `fold.fold`, `fold.all`,
  `fold.any`. Migration: rename `from:` and `in:` to `over:` at
  every call site of the listed functions; positional / pipe-style
  calls like `|> stream.take(up_to: 5)` are unchanged. The other
  `from:` / `in:` labels in the package (`source.range(from:, to:)`,
  `source.iterate(from:, with:)`, `source.unfold(from:, with:)`,
  `scan(over:, from: initial, ...)`, `fold(over:, from: initial, ...)`)
  refer to *initial values* and *directional bounds*, not to the
  container, and are intentionally left unchanged. (#218)

## [0.15.0] - 2026-05-09

### Added

- Property-based tests using
  [metamon](https://github.com/nao1215/metamon) covering the
  cross-target stream core (`source` constructors, `stream`
  combinators, `fold` terminals). Lives in
  `test/datastream_metamon_test.gleam`. Highlights:
  `from_list ↔ to_list` round-trip; `count` matches list length;
  `map` preserves length, agrees with `list.map`, satisfies the
  functor composition law; `filter` is order-preserving and matches
  `list.filter`; chained `filter` is equivalent to a single
  `filter` with `&&`; `take(n) ++ drop(n)` recovers the original;
  `take`/`drop` agree with `list.take`/`list.drop`;
  `take(s, 0)` is empty and `drop(s, 0)` is identity; `append`
  concatenates lengths and content with a two-sided empty identity;
  `range(from: a, to: a + n)` has count `n` and `range(from: x,
  to: x)` is empty; `sum_int`/`first`/`last`/`all`/`any` agree with
  the list equivalents.

## [0.14.0] - 2026-05-08

### Added
- **fold / sink**: `to_string_join(stream:, with: separator)` and the
  `StringTree`-returning sibling `to_string_tree_join/2` are the
  streaming counterpart of `gleam/string.join/2`. They concatenate the
  elements of a `Stream(String)` with `separator` between consecutive
  elements (no leading or trailing separator) and accumulate into a
  `StringTree` so the cost stays `O(total length)` on long streams.
  Use when emitting CSV / NDJSON / log lines / single-line digests
  that need a fixed delimiter without breaking the laziness of the
  upstream pipeline. Available on both `datastream/fold` (canonical)
  and `datastream/sink` (re-export). Empty stream → `""`; single
  element → the element itself with no separator. (#213)

## [0.13.0] - 2026-05-07

### Added

- **source**: `range_strict` and `range_descending` — directional
  siblings of `source.range` that fail loudly on swapped arguments.
  `range_strict(from:, to:)` returns `Error(DescendingNotAllowed)`
  when `from > to`, and `range_descending(from:, to:)` returns
  `Error(AscendingNotAllowed)` when `from < to`. Reach for these
  when the caller's intent is directional (buffer indices, time
  bounds, paginated offsets) and a swapped pair of inputs should
  surface as an error rather than a silent backwards stream.
  `from == to` stays the empty-stream success case on both. (#210)

### Documentation

- **source.range**: hoisted the "argument order signals direction"
  surprise out of the long docstring into a dedicated
  `## Surprising behaviour` callout, with explicit cross-links to
  `gleam/int.range` (stop-EXCLUSIVE, rejects `from > to`) and
  `gleam/list.range` (stop-INCLUSIVE, direction-implicit) so users
  coming from the stdlib can see at a glance which convention
  `source.range` follows. (#210)

## [0.12.0] - 2026-05-07

### Added

- **sink**: every pure terminal that previously lived only in
  `datastream/fold` (`to_list`, `to_string`, `to_string_tree`,
  `to_bit_array`, `count`, `first`, `last`, `fold`, `reduce`, `drain`,
  `all`, `any`, `find`, `sum_int`, `sum_float`, `product_int`,
  `collect_result`, `partition_result`, `partition_map`) is now
  re-exported from `datastream/sink` so a single import covers both
  pure reductions and side-effecting consumers (`each`, `try_each`,
  `println`). New code should reach for `import datastream/sink`; the
  `datastream/fold` module is kept as a backward-compatible alias and
  may be removed in a future major release. The README's Quick Start
  and the Module guide are updated to lead with `sink`. (#203)

- **stream**: `stream.broadcast_bounded(over: Stream(a), into: Int,
  max_queue: Int)` — the bounded fan-out sibling of
  `stream.broadcast`. Each per-consumer queue is capped at
  `max_queue` elements; a fanned-out element that would push any
  queue past the bound triggers a structured panic on the next
  upstream pull instead of letting memory grow until OOM. Use this
  in production fan-outs (HTTP multicast, websocket pub/sub, Kafka
  producer tees, …) where a stalled slow consumer must surface as a
  crash. The `broadcast` docstring now also documents the
  `O(max_pull_distance × n)` worst-case memory footprint of the
  unbounded variant, and the README's new "Backpressure" subsection
  cross-links `buffer`, `broadcast`, and `broadcast_bounded` so
  consumers pick the right tool. (#205)

### Documentation

- **stream**: `take` and `drop` docstrings now spell out the
  `n == 0` resource-handling asymmetry side-by-side: `take(s, 0)`
  closes the upstream eagerly on the first pull; `drop(s, 0)` is the
  identity and does not pre-close. The `take` docstring carries the
  authoritative table, and `drop` cross-references it. Callers
  building `drop(s, 0)` for unknown `n` and discarding the stream
  without consuming it must close `s` themselves; the recommended
  practice (drive through a terminal regardless of which branch the
  runtime took) is documented inline. (#204)

## [0.11.0] - 2026-05-05

### Added

- **text**: `datastream/text.utf8_decode_lossy` is a convenience wrapper
  over `utf8_decode` that drops chunks which fail to decode and yields
  a plain `Stream(String)`. The chunked-bytes → lines → records pipeline
  (the most common shape) now composes directly without a hand-rolled
  `Result(String, Nil) -> Option(String)` shim:
  `chunks |> text.utf8_decode_lossy |> text.lines |> ...`. The strict
  `utf8_decode` remains the right tool when callers need to observe
  decode errors via `fold.partition_result`. README and the
  `ndjson_pipeline_example` are updated to lead with the lossy variant.
  (#200)

## [0.10.0] - 2026-05-04

### Added

- `datastream/javascript/async` is a new JavaScript-only async edge
  adapter module. `to_async_iterable` exposes any synchronous
  `Stream(a)` as a host-consumable `AsyncIterable(a)` while preserving
  `close` semantics on normal completion and early stop. The README now
  documents this as the official async boundary: async input stays in
  host JavaScript until it has been reduced to a bounded value or batch,
  then enters the core through the existing `source.*` constructors.
  (#186)

### Documentation

- **readme**: Two of the strongest end-to-end pipelines —
  `log_pipeline_example` and `ndjson_pipeline_example` — are now inlined
  in the README so first-time readers see a runnable shape before the
  module guide. The "When to use it" section links straight at those
  inlined examples, and the example pipelines catalog table at the
  bottom now points at GitHub blob URLs for one-click access to full
  source. (#197)

## [0.9.0] - 2026-04-30

### Added

- **examples**: `test/examples/` ships five compile-checked
  end-to-end pipelines exercised on every CI build via `gleam test`:
  log-line ingestion (`log_pipeline_example`), HTTP-style
  length-prefixed framing (`length_prefixed_pipeline_example`),
  NDJSON-shaped per-line decoding (`ndjson_pipeline_example`),
  BEAM-only parallel batch processing (`parallel_pipeline_example`),
  and accumulating-validation request processing via `dataprep`
  (`dataprep_pipeline_example`). The README's "When to use" section
  links them all so adopters can map a real workflow to a
  first-party reference. `dataprep` is now a dev-dependency for the
  validation example. (#187)
- **stream**: `stream.buffer_checked` and `stream.chunks_of_checked`
  return `Result(Stream(_), StreamArgError)` instead of panicking
  on a non-positive argument. Use these when `capacity` / `size`
  comes from dynamic input (CLI, config, request parameters); the
  panicking `stream.buffer` and `stream.chunks_of` remain the right
  tool for trusted constants. `StreamArgError` gains a `NotPositive`
  variant for the new "must be `>= 1`" contract. (#189)
- **binary**: `binary.length_prefixed_checked`,
  `binary.length_prefixed_with_checked`, and
  `binary.fixed_size_checked` provide non-panicking variants of the
  framing constructors. The new `BinaryArgError` type exposes
  `InvalidPrefixSize` (for `prefix_size ∉ {1, 2, 4, 8}`) and
  `NotPositiveSize` (for `size < 1`). (#189)
- **erlang/par**: `par.map_unordered_with_checked`,
  `par.map_ordered_with_checked`, `par.each_unordered_with_checked`,
  `par.each_ordered_with_checked`, and `par.merge_with_checked`
  provide non-panicking variants of the parallel constructors. The
  new `ParArgError` type exposes `InvalidMaxWorkers`,
  `BufferLessThanWorkers`, and `InvalidMaxBuffer` so callers can
  diagnose which side of the contract failed. (#189)
- **README**: a "Trusted vs. untrusted constructor inputs" subsection
  documents the split and points dynamic-input callers at the
  `*_checked` variants. (#189)

## [0.8.0] - 2026-04-30

### Added

- **stream**: `stream.take_checked` and `stream.drop_checked` return
  `Result(Stream(a), StreamArgError)` instead of panicking on a
  negative count. Use these for the dynamic-input path (CLI, config,
  request parameters); the panicking `stream.take` and `stream.drop`
  remain the right tool for trusted constants. `StreamArgError` is
  exposed as a public type with the `NegativeCount(function:, given:)`
  variant so callers can route many checked constructors through a
  single handler with meaningful diagnostics. (#189)

## [0.7.0] - 2026-04-29

### Changed

- **source.range** doc-comment now spells out that the function is
  stop-EXCLUSIVE and explicitly contrasts it with `gleam/yielder.range`
  which is stop-INCLUSIVE. Adds runnable examples and a note on the
  off-by-one when porting from `gleam/yielder`. The previous wording
  ("keeping `range` aligned with the surrounding stdlib's `range`")
  was true for `gleam/int.range` (fold-style, stop-exclusive) but
  misleading for users who expected `gleam/yielder.range` semantics
  since `Stream(a)` is the closer analog of `Yielder(a)`. Behaviour
  unchanged. (#181)
- **source.resource / source.try_resource** doc-comment now states
  explicitly that `close` only runs when `open` ran first. With
  lazy-open semantics, terminals that never trigger a pull (notably
  `stream.take(up_to: 0)`) skip both `open` and `close`. The previous
  wording promised `close` on every termination path including
  `stream.take`, which was misleading for the degenerate `take(0)`
  case. A close callback that needs to run unconditionally must be
  arranged at a higher level than the `Stream`. Behaviour unchanged.
  (#182)

## [0.6.0] - 2026-04-29

### Added

- **stream.buffer(stream, prefetch:)** is a new combinator that
  pulls `prefetch` elements ahead from the upstream and yields them
  to the consumer at its pace. The internal queue is refilled back
  to capacity after every consumer pull, so a latency-bound
  upstream (HTTP body bytes, slow disk reads) no longer blocks the
  consumer's per-element work serially — the next upstream pull can
  overlap with the current downstream computation. Capacity must
  be `>= 1`; element type, order, and cardinality are preserved.
  Pure-functional pull-state implementation with no `gleam_erlang`
  / process / FFI dependency, so it runs on both the Erlang and
  JavaScript targets. First sub-task of the Roadmap in #171. (#172)
- **stream.interrupt_when(stream, signal:)** is a new combinator
  that terminates `stream` on the first `True` element from
  `signal`. The signal is `Stream(Bool)` (not `Stream(Nil)` as the
  Roadmap originally proposed) — the boolean carries the
  not-yet / fire-now distinction that `Done` cannot in a pull-based
  model where `Done` is terminal. On every consumer pull the signal
  is checked first: a `True` element closes both the rest of the
  signal and `stream` and yields `Done`; a `False` element is
  consumed and the pull descends into `stream`; a `Done` from the
  signal switches the combinator into a pass-through over `stream`
  (the signal is never re-pulled, matching the `Step` contract).
  Counterpart of `take_while` for *external* termination signals
  (timer expiry, parent-shutdown probe, cancel-token bridge) where
  the decision to stop doesn't depend on the pulled element.
  Cross-target: pure-functional pull-state, no `gleam_erlang` /
  process / FFI dependency. Second sub-task of the Roadmap in
  #171. (#174)
- **stream.broadcast(stream, n)** is a new fan-out combinator: it
  splits a `Stream(a)` into `n` independent consumer streams that
  share a single underlying source. Each consumer pulls at its own
  pace; an element produced by the source is observed by every
  still-alive consumer in order. Use it for the observability-tap
  shape (one consumer drives the main pipeline, another writes
  metrics or logs) without forcing the source to be re-evaluated,
  which matters for resource-backed and otherwise non-replayable
  sources. `n` must be `>= 1`; per-consumer queue is currently
  unbounded — bounded variant with an explicit drop policy is
  follow-up work. Cross-target via the new `internal/ref` mutable
  cell (process-dictionary on Erlang, plain object on JavaScript).
  Third sub-task of the Roadmap in #171. (#176)
- **stream.unzip(stream)** splits a `Stream(#(a, b))` into a pair
  `#(Stream(a), Stream(b))`, the counterpart of `stream.zip`. Built
  on `broadcast` under the hood, so the same per-consumer
  unbounded-queue caveat applies (a pipeline that drives one half
  to completion while the other half lags accumulates the lagging
  half's queue). Cross-target. Fourth sub-task of the Roadmap
  in #171. (#177)
- **datastream/erlang/source.bridge_subject_stream** is a
  workaround helper for the `from_subject` × `par.*` / `time.*` /
  `source.timeout` incompatibility documented on `from_subject`.
  Materialises the upstream into a `List(a)` inside the calling
  (subject-owning) process and reopens it as a process-safe
  list-backed stream, which can then be composed with `par.*` /
  `time.timeout` / `source.timeout` without triggering the BEAM
  owner-only receive constraint. Caveat: buffers the entire
  upstream in memory, so only suitable for bounded subjects.
  BEAM-only. Closes the last open Roadmap follow-up in #171. (#178)

### Internal

- **datastream/internal/ref** is a small cross-target mutable cell
  (`new(value)` / `get(ref)` / `set(ref, value)`). Process-
  dictionary-backed on Erlang via `src/datastream_ref_ffi.erl` and
  one-field-object-backed on JavaScript via
  `src/datastream/internal/ref_ffi.mjs`. Internal to the library
  — `internal_modules = ["datastream/internal/**"]` keeps it out
  of the public surface and the generated docs. Required by
  `broadcast` and `unzip` to share upstream and per-consumer queue
  state across multiple consumer streams; pure-functional pull-
  state cannot express that observation across separate stream
  values without a mutable bridge.

## [0.5.0] - 2026-04-28

### Added

- **fold.to_string**, **fold.to_string_tree**, and **fold.to_bit_array**
  are new terminal folds that materialise a `Stream(String)` /
  `Stream(BitArray)` into a single concatenated value without going
  through `to_list |> string.concat`. They accumulate into a
  `StringTree` / `BytesTree` internally (Erlang `iolist_to_binary`
  on the BEAM, incremental string concatenation on JavaScript), so
  cost is `O(total length)` rather than the `O(n²)` shape of
  `to_list`-then-concat. The shape is the natural completion of a
  text- or byte-output pipeline (NDJSON / CSV export, log
  aggregation, HTTP response bodies). `to_string_tree` is provided
  for callers who want to keep building the tree before producing
  the final `String`. (#168)

## [0.4.0] - 2026-04-28

### Added

- **text.records** groups a `Stream(String)` of lines into a
  `Stream(List(String))` of records separated by blank lines —
  the framing used by Server-Sent Events (SSE), blank-line-separated
  NDJSON variants, mbox / RFC 822 envelopes, and ad-hoc text wire
  formats. Pair with `text.lines` for an end-to-end record decoder
  (`stream |> text.lines |> text.records |> stream.map(parse_event)`).
  Multiple consecutive blank lines collapse to a single separator
  (no empty records, no spurious leading record), and a trailing
  record without a terminating blank line is still emitted so the
  last record is never silently dropped. The previous workaround —
  `string.split("\n\n")` over a buffered `String` — required the
  entire payload up-front; this primitive runs incrementally over
  any chunked source. (#165)

## [0.3.0] - 2026-04-27

### Fixed

- **text.lines** no longer loops infinitely when a source emits
  consecutive empty-string chunks while a `\r` is pending (waiting to
  see if the next character is `\n`). Empty chunks are now skipped in
  that state. (#157, #160)
- **binary.length_prefixed** now rejects frames whose prefix claims
  more bytes than `max_frame_size` (default 16 MiB) immediately with
  `Error(FrameTooLarge(claimed:, max:))`, preventing unbounded memory
  buffering on corrupt or malicious input. A new
  `length_prefixed_with` function accepts an explicit limit. (#158,
  #161)
- **par.map_unordered** and **par.map_ordered** no longer deadlock
  when a worker function panics. Workers are now monitored via
  `process.monitor`; abnormal exits halt the stream with `Done`
  instead of blocking forever. (#156, #162)

### Added

- `binary.FrameTooLarge(claimed:, max:)` variant added to
  `IncompleteFrame` type.
- `binary.length_prefixed_with(over:, prefix_size:, max_frame_size:)`
  for explicit frame-size limits.

### Documentation

- Add "Compatibility with web frameworks" section to README listing
  minimum compatible versions of wisp (≥ 2.0.0), mist (≥ 6.0.0),
  and gleam_httpc (≥ 5.0.0). (#153, #159)
- Document the self-close-on-Done contract in the README Semantics
  section and in `flat_map` / `append` doc comments so users
  understand when `close` is and isn't called. (#163)

## [0.2.0] - 2026-04-25

### Changed

- **BREAKING**: `source.from_bit_array` now panics at construction
  time when the input `BitArray` is not byte-aligned (its bit length
  is not a multiple of 8) instead of silently dropping the trailing
  sub-byte tail. This matches the existing
  `binary.length_prefixed` / `binary.fixed_size` policy of crashing
  on programmer error so callers cannot quietly trust corrupted
  input. (#144)
- **BREAKING**: `binary.length_prefixed` now returns
  `Stream(Result(BitArray, IncompleteFrame))` instead of
  `Stream(BitArray)`. Well-formed frames surface as `Ok(frame)`. When
  the input ends mid-frame (short prefix or short payload), the
  stream emits exactly one
  `Error(IncompleteFrame(expected:, got:))` element before halting
  so callers can distinguish "no more frames" from "truncated final
  frame" — the previous silent-halt behaviour was unsafe for any
  framed protocol that must reject partial messages. The
  `Stream(Result(_, _))` shape mirrors `text.utf8_decode`. (#147)

- **BREAKING**: `stream.take`, `stream.drop`, and `stream.chunks_of`
  now panic at construction time on programmer-error arguments
  instead of silently normalising. Specifically: `take(_, n)` and
  `drop(_, n)` panic when `n < 0` (the `0` case still yields the
  empty stream / the identity respectively, since both are
  mathematically natural); `chunks_of(_, size)` panics when
  `size < 1` (the previous "normalised to 1" behaviour was hiding
  the real bug). This unifies the library's invalid-argument policy
  with `binary.fixed_size` / `binary.length_prefixed` so a user who
  learns the rule for one function can predict the rest. The new
  contract is documented in the `datastream` module-level
  docstring. (#145)

### Added

- `binary.IncompleteFrame(expected:, got:)` type, surfaced by
  `binary.length_prefixed` on truncated input.
- `datastream` module-level "Invalid-argument policy" section
  documenting the unified `panic`-on-bad-arg contract referenced
  from per-function docstrings.

### Documentation

- `text.lines` opening sentence now lists `\n`, `\r\n`, and lone
  `\r` as terminators (matching the actual behaviour and Python's
  `str.splitlines()`). The chunk-boundary paragraph already
  described this; only the opening summary was out of date. (#146)

## [0.1.1] - 2026-04-25

### Changed

- Release workflow pipes `I am not using semantic versioning` into
  `gleam publish -y` so the publish step does not stall on the
  interactive confirmation that Hex requires for non-semver releases.
- README adds Hex version, Hex download count, and CI status badges.

## [0.1.0] - 2026-04-25

### Added

#### Cross-target core

- `datastream`: opaque `Stream(a)` type and `Step(a, state)` pull-result
  enum. Internal constructors `unfold`, `make`, `resource`,
  `try_resource`, and the internal `pull` / `close` operations.
- `datastream/source`: stream constructors — `empty`, `once`,
  `from_list`, `from_bit_array`, `from_option`, `from_result`,
  `from_dict`, `range`, `repeat`, `iterate`, `unfold`. Resource-backed
  constructors `resource` and `try_resource` (with `ResourceError`)
  honouring the spec close contract on every termination path.
- `datastream/stream`: lazy combinators — `map`, `filter`, `take`,
  `drop`, `take_while`, `drop_while`, `append`, `filter_map`,
  `flat_map`, `flatten`, `concat`, `scan`, `map_accum`, `zip`,
  `zip_with`, `intersperse`, `tap`, `dedupe_adjacent`. Chunked
  operations `chunks_of` and `group_adjacent`.
- `datastream/fold`: pure terminals — `to_list`, `count`, `first`,
  `last`, `fold`, `reduce`, `drain`, `all`, `any`, `find`,
  `sum_int`, `sum_float`, `product_int`, `collect_result`,
  `partition_result`, `partition_map`.
- `datastream/sink`: effectful terminals — `each`, `try_each`,
  `println`.
- `datastream/chunk`: opaque `Chunk(a)` type with `empty`, `singleton`,
  `from_list`, `to_list`, `size`, `is_empty`, `map`, `filter`,
  `concat`.
- `datastream/text`: chunk-aware text helpers — `lines`, `split`,
  `utf8_decode`, `utf8_encode`.
- `datastream/binary`: chunk-aware byte framing — `bytes`,
  `length_prefixed`, `fixed_size`, `delimited`.

#### BEAM-only extensions (`@target(erlang)`)

- `datastream/erlang/source`: `from_subject` (Subject bridge with
  poll-based termination), `ticks`, `interval`, `timeout` (per-element
  deadline).
- `datastream/erlang/sink`: `into_subject`.
- `datastream/erlang/par`: bounded-concurrency combinators —
  `map_unordered` / `map_ordered` / `each_unordered` / `each_ordered`
  (each with a `_with` variant for tunable `max_workers` / `max_buffer`),
  `merge` / `merge_with`, and `race`. `max_buffer` enforces a real
  in-flight ceiling via per-combinator back-pressure (ack-gating for
  `merge`, dispatch caps for the `map_*` family). Public defaults
  `default_max_workers = 4` and `default_max_buffer = 16`.
- `datastream/erlang/time`: time-based combinators — `debounce`,
  `throttle`, `sample`, `rate_limit`, `window_time`.
- Internal `datastream/erlang/internal/pump` helper backing the BEAM
  extension worker lifecycle (handshake-spawned stop subjects, real
  `close` callbacks on extension streams).

#### Tooling and release

- GitHub Actions CI matrix running format / typecheck / lint
  (`glinter` with warnings-as-errors) plus `gleam test` on both
  Erlang and JavaScript targets.
- Release workflow that publishes to Hex on `v*` tag push and
  generates a GitHub Release body from the version-tagged CHANGELOG
  section.
- `justfile`, `.mise.toml`, Dependabot config, FUNDING file,
  `glinter` configuration.

#### Documentation

- README with status banner, install / quick start, "When to use"
  guidance, four runnable examples (basic pipeline, line-oriented
  text, binary framing, result-shaped streams), module guide, target
  support matrix, semantics summary.
- `CONTRIBUTING.md` and `SECURITY.md`.
- Module-level doc comments on every public module.

### Notes

- The `dataprep` integration is intentionally NOT shipped in this
  release. The core stays free of any validation-library dependency;
  callers who want `Validated`-shaped collection wire it up with their
  own short helper. A separate companion package may follow.
