# Incremental Flush Refactor - Devlog

## 2026-02-25: ProcessTracker enhancements (step 1 of N)

Implementing the spec from `docs/flush-refactor-spec.md`. Starting with the
foundation layer: `Perfetto.ProcessTracker`.

### What changed

**`lib/perfetto/process_tracker.ex`** -- the pure data structure that tracks
process ancestry and group propagation from BEAM trace messages.

1. **`new/1` with options.** Added `stale_threshold` and `sweep_interval`
   configuration. Default remains `:infinity` (no staleness flushing), matching
   the previous behavior. When `stale_threshold` is set, `sweep_interval`
   defaults to `threshold / 4`.

2. **`handle_trace/2` return type changed from `{tracker, streams}` to
   `{tracker, streams, warnings}`.** The third element is a list of
   `{:stale_process, pid, age_ns}` tuples. Empty list in the common case.
   This is the breaking API change that the Writer will need to adapt to.

3. **`drain/1` return type changed from `{tracker, streams}` to
   `{tracker, streams, warnings}`.** Same shape as `handle_trace`. Every
   drained pending pid now produces a `{:stale_process, pid, age_ns}` warning.

4. **`register_seed/3` return type unchanged** -- stays `{tracker, streams}`.
   Seed registration resolves children deterministically; no staleness involved.

5. **Timestamp watermark tracking.** Every trace message updates an internal
   `watermark` field with the highest timestamp seen (extracted from the last
   element of the trace tuple). This is the tracker's notion of "now" in trace
   time.

6. **Amortized staleness sweeping.** After processing each trace message,
   `maybe_sweep_stale/2` checks whether the watermark has advanced by at least
   `sweep_interval` since `last_sweep_at`. If so, it scans `pending` for entries
   whose oldest buffered event is older than `stale_threshold` behind the
   watermark. Stale entries are force-released with `:unmatched` group and
   removed from `pending`. This bounds sweep cost to a few times per threshold
   window.

7. **`ensure_process_entry_with_group/4`** -- new private helper for staleness
   flushing. Like `ensure_process_entry/3` but forces a specific group
   (`:unmatched`) rather than inheriting from parent.

### What didn't change

- `register_seed/3` API and behavior -- unchanged.
- `prune/2` -- unchanged.
- `group/2`, `get_info/2`, `parent/2` -- unchanged.
- All existing spawn resolution, buffering, and transitive resolution logic --
  unchanged. The staleness machinery is purely additive.

### Tests

All 41 ProcessTracker tests pass (up from 34). New tests cover:

- `new/1` options (`stale_threshold`, `sweep_interval`, defaults)
- Stale pending processes force-released with `:unmatched` group + warning
- Non-stale processes left untouched
- Sweep amortization by `sweep_interval`
- Watermark monotonically tracks highest timestamp
- `drain/1` now returns warnings for each drained pid
- All existing tests updated for the `{tracker, streams, warnings}` return type

### What's next

See step 2 entry below — all spec items are now implemented.

## 2026-02-25: Writer refactor + Formatter simplification (step 2 of 2)

Completed the full refactor described in `docs/flush-refactor-spec.md`. All
spec items implemented in a single pass since they are deeply interconnected.

### What changed

**`lib/formatter/exunit_writer.ex`** — the Writer GenServer, rewritten.

1. **ProcessTracker integration.** All trace messages flow through
   `ProcessTracker.handle_trace/2` before any span/indexing logic.
   `handle_info` collapsed to two clauses (5-tuple and 6-tuple) that
   delegate to `handle_trace_message/2`. The old per-message-type
   pattern matching extracted into `process_single_event/4` which
   handles span open/close, call-stack push/pop, proc_span/spawn_event
   bookkeeping with module-indexed insertion.

2. **`maybe_register_seed/3`.** Writer-private function that recognizes
   ExUnit-specific MFA patterns (`run_module`, `exec_test`, `run`) and
   calls `ProcessTracker.register_seed/3`. Also maintains `pid_roles`
   map to track whether a pid is `:module`, `:test`, or `:spawned`.
   Authoritative roles (`:module`, `:test`) always override `:spawned`,
   making arrival order irrelevant.

3. **Module-indexed data structures.** `completed_spans`, `completed_traces`,
   `proc_spans`, `spawn_events` changed from flat lists/maps to
   `%{module_name | :suite | :unmatched => ...}` maps. Every span/trace
   is inserted at the correct module bucket using `ProcessTracker.group/2`.
   `flush_module` is O(1) lookup instead of O(N) scan.

4. **Deferred flush on `return_from run_module`.** When
   `process_released_events` encounters `return_from` for a `:module`
   span, it records the module name in `modules_ready_to_flush` (MapSet).
   After all released streams are processed, `flush_pending_modules/1`
   drains this set and calls `do_flush_module` for each entry.

5. **Prune on module flush.** After flushing, the Writer calls
   `ProcessTracker.prune/2` for each pid that belonged to the module
   (module runner + spawned process pids from `proc_spans`).

6. **`flush_suite` uses `ProcessTracker.drain/1`.** Releases all
   still-buffered events, processes them through `process_released_events`,
   flushes any non-empty module buckets, then flushes the `:unmatched`
   bucket to the fallback track. Warnings are logged.

7. **Test outcomes pushed eagerly.** Writer handles
   `{:test_outcome, key, state}` casts. Stores in `test_outcomes` map.
   Race between outcome and flush handled via `pending_outcome_spans`:
   if flush fires before outcome arrives, the test span is written
   without annotations and the key recorded; when the outcome later
   arrives, an instant event with debug annotations is emitted at the
   span's end boundary.

8. **Removed state.** `process_info`, `spawn_tree`, `test_to_pid` maps
   removed from Writer state — replaced by `%ProcessTracker{}` queries
   via `group/2`, `get_info/2`, `parent/2`. `pid_roles` map added for
   module/test/spawned rendering decisions.

9. **Removed public API.** `Writer.flush_module/2` removed — no longer
   called externally. `Writer.flush_suite/2` stays as-is.

**`lib/formatter/exunit.ex`** — the Formatter, simplified.

1. **`test_states` map removed.** Test outcomes pushed eagerly to Writer
   via `GenServer.cast(writer, {:test_outcome, key, state})` on each
   `test_finished` event.

2. **`module_finished` is a no-op.** Module flush triggered by the Writer
   when it sees `return_from run_module` trace.

3. **`module_started` unchanged** — already a no-op.

### Tests

All 107 tests pass (16 Writer tests, 41 ProcessTracker tests, rest
Formatter and other modules). Test changes:

- **FAIL/SKIP label test**: Updated to send `:test_outcome` casts before
  `return_from run_module` trace (matching new eager-push flow).
- **Late data test**: Split into two tests — one verifying spawned child
  traces before module flush land on spawned tracks, another verifying
  that truly late data (from pruned pids) goes to the fallback track.
- **Process role tests**: Unchanged — work correctly with `pid_roles` map.
- **Multi-module cleanup test**: Updated to not check removed
  `test_states` field in Formatter state.
- All `Writer.flush_module` calls removed from tests — deferred flush
  handles everything.
