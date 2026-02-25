# ExUnit Formatter: Incremental Flush Refactor

## Problem Statement

The current flush pipeline has two coordination issues and one performance issue:

1. **Flush trigger is late.** The `module_finished` ExUnit event goes through two
   GenServer hops (ExUnit → Formatter → Writer cast) before the Writer flushes.
   The Writer already sees the `return_from run_module` trace message earlier and
   directly — this is the natural flush trigger.

2. **Linear partition scans.** Every `flush_module_packets` call iterates *all*
   remaining `completed_spans`, `completed_traces`, `proc_spans`, and
   `spawn_events` to partition out entries belonging to the flushing module.
   This is O(M × N) across the suite.

3. **Monotonically growing lookup maps.** `process_info`, `spawn_tree`, and
   `test_to_pid` are never pruned, growing for the lifetime of the suite.

## Design

### Flush triggered by `return_from run_module` trace

The Writer triggers the module flush itself when it sees the `return_from` (or
`exception_from`) trace for `ExUnit.Runner.run_module`. At this point:

- All `exec_test` calls have returned (their spans are closed).
- Test outcomes *usually* have arrived via the Formatter's `{:test_outcome}`
  casts, but this is not guaranteed — the outcome casts travel through an
  intermediary (ExUnit → Formatter → Writer) while the `return_from` trace
  arrives directly from the BEAM tracer. See the "Test outcomes pushed eagerly
  to Writer" section below for how the race is handled explicitly.

The Formatter's `handle_cast({:module_finished, ...})` becomes a no-op (or is
removed). `flush_module/2` and `flush_suite/2` remain as the Writer's internal
flush entry points but are no longer called from the Formatter for per-module
flushes.

### Test outcomes pushed eagerly to Writer

On each `test_finished`, the Formatter casts `{:test_outcome, test_key, state}`
to the Writer. The Writer stores these in a map `test_outcomes :: %{test_key => state}`.

**Race between outcomes and flush.** The `test_finished` event is forwarded by
the Formatter (ExUnit → Formatter → Writer), while the `return_from run_module`
trace arrives directly at the Writer from the BEAM tracer. These are messages
from different senders, so BEAM message ordering provides no arrival guarantee.
In practice the outcome usually wins, but under Formatter backlog the flush can
fire first.

The Writer handles this explicitly with a two-phase approach:

1. **Outcome arrives before flush** (common case): stored in `test_outcomes`.
   During `flush_module`, the Writer finds the outcome and attaches it as debug
   annotations on the test span's `end_slice`.

2. **Flush arrives before outcome** (race case): during `flush_module`, test
   spans whose outcome is not yet in `test_outcomes` are written *without*
   outcome annotations. Their `test_key` is recorded in a set
   `pending_outcome_spans :: %{test_key => {track_uuid, end_ts}}`. When the
   `{:test_outcome, key, state}` cast later arrives and finds a match in
   `pending_outcome_spans`, the Writer emits a `Perfetto.instant/3` event at
   `end_ts` on the same track carrying the outcome debug annotations, then
   removes the entry. An instant event is used rather than a second `end_slice`
   because Perfetto's trace format does not merge debug annotations across
   multiple `TYPE_SLICE_END` events for the same slice — a second `end_slice`
   would be interpreted as closing a different (non-existent) slice. The instant
   appears at the slice's end boundary and is visible in the Perfetto UI when the
   slice is selected.

3. **Suite flush cleanup**: any entries remaining in `pending_outcome_spans` at
   `flush_suite` time are written without annotations (the outcome never arrived,
   or the test was killed). The set is then cleared.

This eliminates the ordering assumption entirely — both arrival orders produce
correct output, with the common case incurring zero extra work.

When building packets during module flush, the Writer:

- Uses the test name as-is for the `begin_slice` `name` field (no FAIL/SKIP prefix).
- Attaches the outcome as structured debug annotations on the `end_slice`:

  ```elixir
  Perfetto.end_slice(uuid, span.end_ts + offset,
    sequence_id: uuid,
    debug: %{"outcome" => format_outcome(test_state)}
  )
  ```

  For failed tests, this can include failure details (message, stacktrace) in
  the debug annotations, giving richer data in the Perfetto UI than a name prefix.

- Skipped/excluded tests produce no `exec_test` trace and therefore no spans.
  They are ignored — there is nothing meaningful to show in the trace.

### ProcessTracker as the trace ingestion layer

All trace messages flow through `Perfetto.ProcessTracker` before the Writer
looks at them individually. The Writer holds a `%ProcessTracker{}` in its state
and feeds every `handle_info` trace tuple through `ProcessTracker.handle_trace/2`
as the first step — before any span, call-stack, or indexing logic runs. The
Writer never pattern-matches on trace message types directly; it only processes
the events that `handle_trace` releases.

`handle_trace/2` returns `{tracker, streams, warnings}`:

- `streams` — `%{pid => [event]}` where each event is the original trace tuple.
  Every pid in the streams has a known group (module name). The Writer processes
  these events through its span/call-stack/indexing logic, using
  `ProcessTracker.group(tracker, pid)` to index by module.
- `warnings` — `[{:stale_process, pid, age_ns}]` in the normal case this is
  `[]`. Non-empty when staleness flushing triggers (see below). The Writer logs
  these via `Logger.warning/1`.

The Writer's `handle_info` for trace messages collapses to:

```elixir
def handle_info({:trace_ts, _, _, _, _} = msg, state) do
  tracker = maybe_register_seed(state.tracker, msg)
  {tracker, streams, warnings} = ProcessTracker.handle_trace(tracker, msg)
  state = %{state | tracker: tracker}
  state = log_tracker_warnings(state, warnings)
  state = Enum.reduce(streams, state, &process_released_events/2)
  state = flush_pending_modules(state)
  {:noreply, state}
end

# same clause for 6-tuple trace messages
def handle_info({:trace_ts, _, _, _, _, _} = msg, state) do
  # identical body
end
```

**Deferred flush.** `process_released_events` does *not* flush inline when it
encounters a `return_from run_module` event. Instead, it records the module name
in `state.modules_ready_to_flush` (a `MapSet`). After the `Enum.reduce` over all
released streams completes, `flush_pending_modules/1` drains this set and calls
`flush_module` for each entry. This ensures that all events from the same
`handle_trace` batch — including events from child processes released alongside
the module runner — are indexed before the flush reads the module's buckets.

`maybe_register_seed/2` is a Writer-private function that pattern-matches on
`:call` traces for `run_module` / `exec_test` and calls
`ProcessTracker.register_seed/3`. For all other messages it returns the tracker
unchanged. This keeps ExUnit-specific MFA knowledge in the Writer.

`process_released_events({pid, events}, state)` contains the span open/close,
call-stack push/pop, proc_span/spawn_event bookkeeping, and module-indexed
insertion logic that currently lives across the individual `handle_info` clauses.
The key difference: by the time this function runs, the pid's group is guaranteed
known, so every insertion can be indexed by module unconditionally.

`ProcessTracker` is a pure data structure (no GenServer) that:

- Handles both `:spawn` (parent-side) and `:spawned` (child-side) messages,
  resolving whichever arrives first and treating the second as a no-op.
- Buffers a child's trace events until the parent-child link is established and
  the group (module) is propagated. This is transitive: if C spawns G while C
  is still buffered, G's events are held until C resolves, which resolves G.
- Tracks the timestamp of the most recently seen trace event as its notion of
  "now" (trace timebase). Uses this for staleness detection (see below).
- Guarantees that every event released in `streams` belongs to a pid whose group
  is already known. The Writer can therefore index by module unconditionally —
  no `nil`-bucket needed for spawn races.

**Seed registration.** Root processes (the ExUnit runner, module runners) are
registered via `ProcessTracker.register_seed/3` with a known group.
`ProcessTracker` itself is domain-agnostic — it does not know about ExUnit MFA
patterns. Instead, the Writer calls `register_seed/3` *before* calling
`handle_trace/2` when it recognizes a seed-worthy trace message (`:call` for
`run_module` or `exec_test`). Because both calls happen synchronously within the
same `handle_info` clause, the seed is registered before the event is fed to the
tracker, so any children whose `:spawned` arrived earlier are resolved
immediately and their buffered events included in the returned streams.

**Staleness flushing.** The tracker updates its internal timestamp watermark from
each incoming event's timestamp. Periodically it sweeps all entries in `pending`
— any whose oldest buffered event is older than `stale_threshold` (in trace-time
nanoseconds) behind the current watermark are force-released into `streams` with
an `:unmatched` group, and a corresponding `{:stale_process, pid, age_ns}`
warning is appended. This runs on the trace event timebase, not wall-clock time, so it is
immune to processing lag from mailbox backlog.

To avoid O(P) work on every trace message (where P = pending pids), the sweep is
**amortized**: it runs only when the watermark has advanced by at least
`sweep_interval` nanoseconds since the last sweep (default: `stale_threshold / 4`).
This bounds the sweep to at most a few times per threshold window while still
catching stale entries promptly. The threshold and sweep interval are configurable
at `ProcessTracker.new/1` time:

```elixir
ProcessTracker.new(stale_threshold: System.convert_time_unit(1, :second, :nanosecond))
```

Tests can set a low threshold for easy verification. Production uses a
conservative value (1 second of trace time is far beyond any expected
spawn-resolution delay).

**Teardown.** During `flush_suite`, the Writer calls `ProcessTracker.drain/1` to
release all still-buffered events unconditionally. Returns
`{tracker, streams, warnings}` with the same shape as `handle_trace`, where
warnings include `{:stale_process, pid, age_ns}` for every drained pid. Drained
pids that have no resolved group are assigned the `:unmatched` group (same as
staleness flushing). These go into the `:unmatched` bucket for best-effort output.

**Pruning.** After a module flushes, the Writer calls `ProcessTracker.prune/2`
for each pid that belonged to that module, removing it from `processes`,
`spawn_tree`, and `pending`. The set of pids to prune is the union of:
the module runner pid (from the `return_from run_module` event that triggered
the flush) and the keys of `proc_spans[module]` (which contains every pid that
was spawned under and attributed to the module). This keeps the tracker bounded
by the number of concurrently alive traced processes.

**Late messages for pruned pids.** BEAM trace delivery is ordered per traced
process, and `return_from run_module` is the last trace event for the module
runner. Child processes have already exited (their `:exit` traces arrived before
`run_module` returned). Therefore no further trace messages should arrive for
pruned pids under normal operation. If a message does arrive for an unknown pid
(e.g., due to a tracing misconfiguration), `ProcessTracker.handle_trace/2`
treats it as a new unresolved pid — it enters `pending` and will eventually be
caught by staleness flushing or `drain/1`.

### Index accumulated data by module at insertion time

Replace flat lists with module-keyed maps so that flush is O(1) lookup instead
of O(N) scan. Because `ProcessTracker` guarantees that a pid's group (module) is
known before any of its events are released (either via normal resolution or
staleness flushing), every span/trace/proc_span entry can be indexed by module
at insertion time. Stale-flushed events arrive with an `:unmatched` group and are
indexed under the `:unmatched` key.

#### `completed_spans`

Currently: `completed_spans :: [span]` (flat list, partitioned by linear scan).

Change to: `completed_spans :: %{module_name | :suite | :unmatched => [span]}`.

When `close_span` completes a span, the pid's group is already known (from
`ProcessTracker.group/2`). Insert into the correct module bucket. Stale-flushed
spans (group = `:unmatched`) go into `:unmatched`.

#### `completed_traces`

Currently: `completed_traces :: [trace]` (flat list).

Change to: `completed_traces :: %{module_name | :unmatched => [trace]}`.

When `handle_user_trace_return` completes a trace, look up the pid's group and
insert into the correct bucket.

#### `proc_spans` and `spawn_events`

Currently: `proc_spans :: %{pid => info}`, `spawn_events :: [event]` (partitioned
by linear scan).

Change `proc_spans` to: `proc_spans :: %{module_name | :unmatched => %{pid => info}}`.

Change `spawn_events` to: `spawn_events :: %{module_name | :unmatched => [event]}`.

Spawn bookkeeping is handled by `process_released_events`: when a `:spawn` or
`:spawned` event is released from the tracker, the child's group is known, so
both the proc_span and spawn_event are indexed by module immediately.

### Handle both `:spawn` and `:spawned` trace messages

**Delegated to `Perfetto.ProcessTracker`.** The tracker handles both
`{:trace_ts, parent, :spawn, child, mfa, ts}` and
`{:trace_ts, child, :spawned, parent, mfa, ts}`, resolving whichever arrives
first and treating the second as a no-op. It also buffers a child's events
until the parent-child link is known, eliminating the race where a child's
`:call` events arrive before the parent's `:spawn`.

See the "ProcessTracker as the trace ingestion layer" section above for details.

### Prune lookup maps on module flush

With module-indexed data structures, all spans/traces/proc_spans are bucketed by
module at insertion time. `ProcessTracker` guarantees that group (module)
attribution happens before any events are released, so no post-insertion lookups
of `process_info` are needed for attribution.

After a module flushes, the Writer calls `ProcessTracker.prune/2` for each pid
that belonged to that module (the module runner pid plus the keys of
`proc_spans[module]`), removing them from the tracker's `processes`,
`spawn_tree`, and `pending` maps.

The Writer's `test_to_pid` map is removed entirely — it is maintained in the
current code but never read. Test identity is resolved through
`process_info[pid].test_key` → `test_outcomes[test_key]`, so the reverse index
serves no purpose.

This keeps both the tracker and Writer maps bounded by the number of concurrently
alive traced processes rather than growing monotonically over the suite.

### Simplify `flush_late_module_data`

Stale processes are flushed incrementally during normal processing (via the
trace-timebase staleness check in `handle_trace`), so by the time `flush_suite`
runs, the `:unmatched` bucket typically contains very little.

During `flush_suite`, the Writer calls `ProcessTracker.drain/1` to release any
still-buffered events unconditionally (e.g., processes whose spawn chain was
never completed). These are processed through `process_released_events` and
indexed — those with a resolved group go to their module bucket, the rest go to
`:unmatched`. Then the Writer flushes any non-empty module buckets that
accumulated after per-module flushes, plus the `:unmatched` bucket as a
catch-all. Only buckets with data produce any work.

If `drain/1` returns warnings, the Writer logs them. This provides visibility
into how many processes were never properly resolved — useful for diagnosing
trace configuration issues (e.g., missing trace flags).

### Formatter simplification

After these changes the Formatter's responsibilities are:

- `suite_started`: Read config, start Writer.
- `test_finished`: Cast `{:test_outcome, {test.module, test.name}, test.state}` to Writer.
- `suite_finished`: Call `Writer.flush_suite/2` (sync), print output path.
- `module_started`, `module_finished`: No-op.

The `test_states` map in the Formatter's state is removed.

## Data Flow (After)

```
Formatter (GenServer)                Writer (GenServer, trace target)
========================            ===================================

suite_started                  -->  init: open file, write suite track desc,
                                    start :erlang.trace,
                                    create %ProcessTracker{} with stale_threshold

test_finished(test)            -->  handle_cast {:test_outcome, key, state}
                                      stores in test_outcomes map
                                      if key in pending_outcome_spans:
                                        emit instant event at end_ts with
                                          outcome debug annotations
                                        remove from pending_outcome_spans

                                     handle_info {:trace_ts, ...}
                                     Writer checks for seed MFAs first:
                                       tracker = maybe_register_seed(tracker, msg)

                                     ALL trace messages go through ProcessTracker
                                     BEFORE any span/indexing logic:

                                       {tracker, streams, warnings} =
                                         ProcessTracker.handle_trace(tracker, msg)

                                     handle_trace internally:
                                       1. updates timestamp watermark
                                       2. processes spawn/spawned resolution
                                       3. buffers or releases events
                                       4. periodically sweeps pending for stale
                                          entries (amortized by sweep_interval,
                                          on trace timebase)
                                       5. force-releases stale entries with
                                           :unmatched group + warning

                                      Writer then:
                                        log_tracker_warnings(warnings)
                                        for each {pid, events} in streams:
                                          group = ProcessTracker.group(tracker, pid)
                                          process_released_events:
                                            - open/close spans (indexed by group)
                                            - push/pop call stacks
                                            - record proc_spans (indexed by group)
                                            - record spawn_events (indexed by group)
                                            - stale pids (group=:unmatched)
                                            - return_from run_module →
                                                add module to modules_ready_to_flush

                                      after all streams processed,
                                      flush_pending_modules drains
                                      modules_ready_to_flush and for each:
                                         - pop completed_spans[module]
                                         - pop completed_traces[module]
                                         - pop proc_spans[module]
                                         - pop spawn_events[module]
                                         - look up test_outcomes for debug annotations
                                           (tests without outcomes yet →
                                            pending_outcome_spans)
                                         - encode + write packets
                                         - ProcessTracker.prune(tracker, pid)
                                           for each pid in the module

suite_finished                 -->  flush_suite:
                                       - teardown tracing
                                       - {tracker, streams, warnings} =
                                           ProcessTracker.drain(tracker)
                                       - log warnings
                                       - process_released_events for drained streams
                                       - flush any non-empty module buckets
                                       - flush :unmatched bucket
                                       - write remaining pending_outcome_spans
                                         without annotations, clear the set
                                       - write suite span
                                       - close file
```

## Migration Notes

- `Writer.flush_module/2` public API can be removed (no longer called externally).
- `Writer.flush_suite/2` public API stays as-is (called by Formatter for sync
  close). Internal implementation changes to add `drain`, drained-stream
  processing, and `pending_outcome_spans` cleanup.
- `Writer.write_packets/2` stays (used for initial suite track descriptor).
- The `flush_module` cast handler becomes internal, triggered when
  `process_released_events` encounters a `return_from run_module` trace.
- `flush_late_module_data` is simplified but not removed — the `:unmatched`
  bucket and any module buckets that accumulated after per-module flushes still
  need handling during `flush_suite`.
- The Writer's `process_info` and `spawn_tree` maps are replaced by
  `%ProcessTracker{}` in the Writer state. The Writer queries group/parent info
  via `ProcessTracker.group/2`, `ProcessTracker.get_info/2`, and
  `ProcessTracker.parent/2` instead of direct map lookups.
- The Writer's `handle_info` clauses for trace messages collapse into two
  clauses (5-tuple and 6-tuple) that both delegate to `ProcessTracker.handle_trace/2`.
  The current per-message-type pattern matching is extracted into
  `process_released_events/2`, which handles the span/call-stack/indexing logic
  for events that ProcessTracker has released. This function replaces the
  direct `process_info`/`spawn_tree` manipulation.
- `ProcessTracker.handle_trace/2` return type changes from `{tracker, streams}`
  to `{tracker, streams, warnings}`. `ProcessTracker.drain/1` also changes to
  `{tracker, streams, warnings}` (it already conceptually releases buffered
  events; warnings now report `{:stale_process, pid, age_ns}` for each drained
  pid). `ProcessTracker.register_seed/3` keeps its `{tracker, streams}` return
  — seed registration resolves children deterministically, never producing stale
  entries, so warnings are not applicable.
- `ProcessTracker` gains `stale_threshold` and `sweep_interval` options (set
  via `new/1`), internal timestamp watermark tracking, and amortized pending
  sweeps.
- The Writer's `test_to_pid` map is removed (currently maintained but never
  read). A new `pending_outcome_spans` map is added to handle the race between
  test outcome casts and module flush — see "Test outcomes pushed eagerly to
  Writer" section.
- `call_stacks` (user trace call stacks) remain per-pid in the Writer state,
  not module-indexed. They are bounded by active call depth and pruned naturally
  when return events arrive, so they don't need the same treatment as the
  accumulated collections.
- `open_spans` remain per-pid in the Writer state (not module-indexed). By the
  time `return_from run_module` fires, all `exec_test` calls have returned and
  their spans are closed, so no open spans should belong to the flushing module.
  As a defensive measure, `flush_module` should assert that no open spans remain
  for pids being pruned, logging a warning and force-closing any that do (same
  safety-net pattern as the current `:exit` handler).

## Out of Scope

- Configurable buffer sizes / flush thresholds (not needed; structural flush is correct).
- Streaming per-event writes (possible since proto format allows it, but
  module-level batching is a good balance of memory use vs write syscall overhead).
- Changes to the Perfetto proto encoding layer (`Perfetto.encode/1`, MiniPB).
