# Flush Refactor: Implementation Issues

## Fixed

### `register_seed` streams discarded in `maybe_register_seed`

**Severity:** Critical — silent data loss under real-world trace ordering.

**Location:** `lib/formatter/exunit_writer.ex` — `maybe_register_seed/3` (lines 266–301)

**Problem:** The spec requires that `register_seed` is called before `handle_trace`
so that children whose `:spawned` arrived before the seed registration are resolved
immediately and their buffered events returned in `streams`. All three call sites
discarded these streams:

```elixir
{tracker, _streams} = ProcessTracker.register_seed(tracker, pid, module_name)
```

When a child's `:spawned` arrives before its parent is registered as a seed (e.g., a
test process's events arriving before `run_module`), the child's buffered events are
silently lost. The child is resolved and has a group, but its buffered trace events
— including `:call`, `:return_from`, `:exit` — are never processed through
`process_released_events`. This means spans, user traces, and proc_spans for that
child are missing from the output.

**Reproduction:** A test pid sends `:spawned` and a traced `:call` before the
module runner's `run_module` `:call` arrives. The traced call never appears in the
output.

**Fix:** Changed `maybe_register_seed` to return `{tracker, pid_roles, streams}`.
The caller merges seed streams with `handle_trace` streams before processing.

---

### `oldest_event_age` is O(n) per pending process

**Severity:** Low — only affects sweep performance with deeply-buffered processes.

**Location:** `lib/perfetto/process_tracker.ex`

**Problem:** The pending buffer is stored in reverse arrival order (newest first).
`oldest_event_age` calls `List.last/1` to find the oldest event's timestamp, which
traverses the entire list. This runs for every pending process during each staleness
sweep.

**Fix:** Added `oldest_ts` to the pending map, set once on creation from the first
buffered event's timestamp. `oldest_event_age` now reads this field directly — O(1).

---

### `update_proc_span_exit` scans all module buckets on miss

**Severity:** Low — the fallback path is rarely hit in practice.

**Location:** `lib/formatter/exunit_writer.ex`

**Problem:** When a process's exit event arrives and its pid is not found in the
expected module bucket of `proc_spans`, the function falls back to iterating all
module buckets. This is the O(M×N) scan pattern the spec was designed to eliminate.

**Fix:** Removed the fallback scan. On miss, logs a debug message and returns state
unchanged. The primary lookup should always succeed since `ProcessTracker` guarantees
group assignment before event release.

---

### Dead code in `do_flush_module` packet building

**Severity:** Cosmetic — no functional impact.

**Location:** `lib/formatter/exunit_writer.ex`

**Problem:** Inside the `Enum.flat_map` that builds span packets, there was a dead
branch that evaluated `state.pending_outcome_spans` but discarded the result.

**Fix:** Removed the dead branch. The `pending_outcome_spans` recording is handled
correctly in the `Enum.reduce` below.
