# Filter Spawned Process Tracks to Test Descendants Only

## Problem

The ExUnit Perfetto formatter captures and writes tracks for every spawned process
that inherits tracing via `:set_on_spawn`. This includes ExUnit infrastructure
processes that add visual noise without useful information:

- `setup_all` runner process (one per module with setup_all)
- `ExUnit.OnExitHandler` processes
- `ExUnit.CaptureLog` wrapper processes
- Any other ExUnit-internal spawns

We only want spawned process tracks for processes that **descend from a test
process** — i.e., processes spawned inside test body or setup callbacks.

## ExUnit Process Hierarchy

From `ExUnit.Runner` source, each test module execution spawns:

```
suite_runner (:suite role)
  └── module_runner (:module role)  — via spawn_modules/4 spawn_monitor
        ├── setup_all_process (:spawned)  — via run_setup_all/4 spawn_monitor
        │     └── user setup_all spawns   — EXCLUDED (no :test ancestor)
        │
        └── test_process (:test role)     — via spawn_test_monitor/4, seeded by exec_test
              ├── setup callback spawns   — INCLUDED (test descendant)
              └── test body spawns        — INCLUDED (test descendant)
                    └── grandchild spawns — INCLUDED (transitive)
```

The Writer already filters `:module` and `:test` role pids from spawned tracks
(they get structural spans on the module track). The gap is that `:spawned` role
pids are all treated equally — ExUnit infra and user code alike.

## Solution: Two-Part Change

### Part 1: ProcessTracker returns ordered streams

**File: `lib/perfetto/process_tracker.ex`**

Change the `streams` return type from `%{pid => [events]}` (map) to
`[{pid, [events]}]` (ordered list).

`resolve_child` already resolves parent → child → grandchild in that order
internally. The map return type discards this ordering. Switching to an ordered
list preserves it, guaranteeing that **within a single `handle_trace` or
`register_seed` call, parent entries appear before child entries**.

#### Type change

```elixir
# Before
@type streams :: %{pid() => [tuple()]}

# After
@type streams :: [{pid(), [tuple()]}]
```

#### Changes by location

**`resolve_child/5`** (around line 446):

```elixir
# Before (line 469):
streams = if buffer != [], do: %{child => buffer}, else: %{}

# After:
streams = if buffer != [], do: [{child, buffer}], else: []
```

```elixir
# Before (line 476-478) — waiter reduce:
Enum.reduce(waiters, {tracker, streams}, fn {grandchild, gc_mfa, gc_ts}, {trk, acc} ->
  {trk, new_streams} = resolve_child(trk, child, grandchild, gc_mfa, gc_ts)
  {trk, merge_streams(acc, new_streams)}
end)

# After:
Enum.reduce(waiters, {tracker, streams}, fn {grandchild, gc_mfa, gc_ts}, {trk, acc} ->
  {trk, new_streams} = resolve_child(trk, child, grandchild, gc_mfa, gc_ts)
  {trk, acc ++ new_streams}
end)
```

**`handle_spawn/5`** (around line 392):

```elixir
# Before (line 404):
{tracker, %{}}

# After:
{tracker, []}
```

```elixir
# Before (line 413):
{tracker, merge_streams(%{parent => [spawn_msg]}, child_streams)}

# After:
{tracker, [{parent, [spawn_msg]} | child_streams]}
```

**`handle_spawned/5`** (around line 417):

```elixir
# Before (line 422):
{tracker, %{child => [spawned_msg]}}

# After:
{tracker, [{child, [spawned_msg]}]}
```

```elixir
# Before (line 431):
{tracker, %{}}

# After:
{tracker, []}
```

```elixir
# Before (line 438):
# (new pending entry — no streams)
{tracker, %{}}

# After:
{tracker, []}
```

**`handle_trace/2` for `:exit`** (around line 211):

```elixir
# Before (line 218):
{tracker, %{pid => [msg]}}
# and (line 222):
{tracker, %{}}

# After:
{tracker, [{pid, [msg]}]}
# and:
{tracker, []}
```

**`handle_trace/2` generic** (around line 228):

```elixir
# Before (line 236):
{tracker, %{pid => [msg]}}
# and (line 240):
{tracker, %{}}

# After:
{tracker, [{pid, [msg]}]}
# and:
{tracker, []}
```

**`handle_trace/2` catch-all** (around line 246):

```elixir
# Before:
{tracker, %{}, []}

# After:
{tracker, [], []}
```

**`register_seed/3`** (around line 163):

```elixir
# Before (line 173):
Enum.reduce(children, {tracker, %{}}, fn {child_pid, pending}, {trk, acc} ->
  {trk, new_streams} = resolve_child(trk, pid, child_pid, pending.mfa, pending.ts)
  {trk, merge_streams(acc, new_streams)}
end)

# After:
Enum.reduce(children, {tracker, []}, fn {child_pid, pending}, {trk, acc} ->
  {trk, new_streams} = resolve_child(trk, pid, child_pid, pending.mfa, pending.ts)
  {trk, acc ++ new_streams}
end)
```

**`sweep_stale/3`** (around line 348):

```elixir
# Before (line 367):
{new_streams, tracker} =
  Enum.reduce(stale_pids, {%{}, tracker}, fn {pid, pending}, {acc, trk} ->
    trk = ensure_process_entry_with_group(trk, pid, pending, :unmatched)
    buffer = :lists.reverse(pending.buffer)
    trk = %{trk | pending: Map.delete(trk.pending, pid)}
    {Map.put(acc, pid, buffer), trk}
  end)

# After:
{new_streams, tracker} =
  Enum.reduce(stale_pids, {[], tracker}, fn {pid, pending}, {acc, trk} ->
    trk = ensure_process_entry_with_group(trk, pid, pending, :unmatched)
    buffer = :lists.reverse(pending.buffer)
    trk = %{trk | pending: Map.delete(trk.pending, pid)}
    {[{pid, buffer} | acc], trk}
  end)
```

```elixir
# Before (line 375):
{tracker, merge_streams(streams, new_streams), warnings}

# After:
{tracker, streams ++ new_streams, warnings}
```

```elixir
# Before (line 363):
{tracker, streams, []}

# After (no change needed — streams is already whatever was passed in):
{tracker, streams, []}
```

**`maybe_sweep_stale/2`** (around line 331):

```elixir
# Before (line 334):
{tracker, streams, []}

# After (no change — streams passes through):
{tracker, streams, []}
```

**`drain/1`** (around line 286):

```elixir
# Before (line 290-296):
{streams, warnings, tracker} =
  Enum.reduce(tracker.pending, {%{}, [], tracker}, fn {child_pid, pending},
                                                      {acc, warns, trk} ->
    trk = ensure_process_entry(trk, child_pid, pending)
    age = oldest_event_age(pending, watermark)
    warns = [{:stale_process, child_pid, age} | warns]
    {Map.put(acc, child_pid, :lists.reverse(pending.buffer)), warns, trk}
  end)

# After:
{streams, warnings, tracker} =
  Enum.reduce(tracker.pending, {[], [], tracker}, fn {child_pid, pending},
                                                     {acc, warns, trk} ->
    trk = ensure_process_entry(trk, child_pid, pending)
    age = oldest_event_age(pending, watermark)
    warns = [{:stale_process, child_pid, age} | warns]
    {[{child_pid, :lists.reverse(pending.buffer)} | acc], warns, trk}
  end)
```

**Delete `merge_streams/2`** (lines 482-487) — no longer needed.

### Part 2: Writer — eager test-descendant propagation

**File: `lib/formatter/exunit_writer.ex`**

#### New state field

Add to the initial state map in `init/1` (around line 64):

```elixir
# Set of pids known to descend from a :test-role process
test_descendants: MapSet.new(),
```

#### Propagation in spawn event handler

In `process_single_event` for `:spawn` (around line 540), after determining
`child_role == :spawned`, add test-descendant propagation:

```elixir
# After line 556 (%{state | pid_roles: pid_roles}):

is_test_descendant =
  Map.get(state.pid_roles, parent_pid) == :test or
  MapSet.member?(state.test_descendants, parent_pid)

state =
  if is_test_descendant,
    do: %{state | test_descendants: MapSet.put(state.test_descendants, child_pid)},
    else: state
```

This is O(1) per spawn event. It's correct because the ordered streams from
Part 1 guarantee that parent entries are processed before child entries within
a single `handle_trace` batch.

### Part 3: Writer — filter spawned tracks at flush time

**File: `lib/formatter/exunit_writer.ex`**

In `do_flush_module/2` (around lines 878-895), after collecting the raw data
and before building packets, filter to test descendants only:

```elixir
# After getting matched_procs (around line 884):
matched_procs =
  Map.filter(matched_procs, fn {pid, _} ->
    MapSet.member?(state.test_descendants, pid)
  end)

# After getting module_spawn_events (around line 893):
module_spawn_events =
  Enum.filter(module_spawn_events, fn event ->
    MapSet.member?(state.test_descendants, event.child_pid)
  end)

# After splitting direct_traces/spawned_traces (around line 870):
spawned_traces =
  Enum.filter(spawned_traces, fn trace ->
    MapSet.member?(state.test_descendants, trace.pid)
  end)
```

### Part 4: Writer — adapt to ordered list streams

**File: `lib/formatter/exunit_writer.ex`**

#### Replace `merge_released_streams`

```elixir
# Before (lines 211-215):
defp merge_released_streams(a, b) when map_size(a) == 0, do: b
defp merge_released_streams(a, b) when map_size(b) == 0, do: a
defp merge_released_streams(a, b) do
  Map.merge(a, b, fn _pid, events_a, events_b -> events_a ++ events_b end)
end

# After — just delete the function and inline ++ at the call site (line 173):
all_streams = seed_streams ++ streams
```

#### Debug counting (around line 176)

```elixir
# Before:
if map_size(all_streams) > 0 do
  total = all_streams |> Map.values() |> Enum.map(&length/1) |> Enum.sum()

# After:
if all_streams != [] do
  total = all_streams |> Enum.map(fn {_pid, evts} -> length(evts) end) |> Enum.sum()
```

#### Drain debug (around line 292)

```elixir
# Before:
if map_size(streams) > 0 do
  drain_events = streams |> Map.values() |> Enum.map(&length/1) |> Enum.sum()
  IO.puts("[perfetto] drain released #{drain_events} events for #{map_size(streams)} pids")

# After:
if streams != [] do
  drain_events = streams |> Enum.map(fn {_pid, evts} -> length(evts) end) |> Enum.sum()
  IO.puts("[perfetto] drain released #{drain_events} events for #{length(streams)} pids")
```

#### `Enum.reduce` over streams

The existing `Enum.reduce(all_streams, state, &process_released_events/2)` at
line 191 works unchanged — both maps and lists of `{key, value}` tuples iterate
as `{pid, events}` pairs.

Similarly `Enum.reduce(streams, state, &process_released_events/2)` at line 300
works unchanged.

### Part 5: Test updates

#### ProcessTracker tests (`test/formatter/process_tracker_test.exs`)

**`feed_all` helper** — accumulates across multiple `handle_trace` calls into a
map (ordering across separate calls is irrelevant, only within a single call):

```elixir
defp feed_all(tracker, messages) do
  Enum.reduce(messages, {tracker, %{}}, fn msg, {trk, acc} ->
    {trk, streams, _warnings} = ProcessTracker.handle_trace(trk, msg)
    streams_map = Map.new(streams)
    {trk, merge_streams(acc, streams_map)}
  end)
end
```

**Individual `handle_trace` assertions** — change from map to ordered list.
Examples:

```elixir
# Before:
assert streams == %{parent => [spawn]}
assert streams == %{}
assert Map.has_key?(streams, child)

# After:
assert streams == [{parent, [spawn]}]
assert streams == []
assert List.keymember?(streams, child, 0)
```

For assertions that check both parent and child streams from a single
`handle_trace` call, the ordered list also verifies parent-before-child order:

```elixir
# Before:
assert streams == %{parent => [spawn], child => [spawned, call]}

# After:
assert streams == [{parent, [spawn]}, {child, [spawned, call]}]
```

For `register_seed` stream assertions, same pattern:

```elixir
# Before:
{tracker, streams} = ProcessTracker.register_seed(tracker, parent, :group_a)
assert streams[child] == [spawned_msg(child, parent), child_call]

# After:
{tracker, streams} = ProcessTracker.register_seed(tracker, parent, :group_a)
assert List.keyfind(streams, child, 0) == {child, [spawned_msg(child, parent), child_call]}
```

#### Writer tests (`test/formatter/exunit_writer_test.exs`)

Add new tests:

1. **Test-descendant spawned process gets a track**: Seed a pid as `:test` via
   `exec_test` trace, then spawn a child from it. Verify the child gets a
   spawned track in the flushed output.

2. **Non-test-descendant spawned process is filtered**: Spawn a child from a
   `:module`-role pid (simulating setup_all). Verify no spawned track appears.

3. **Transitive test descendant**: Test pid spawns child, child spawns
   grandchild. Verify grandchild gets a track.

Existing spawn tracking tests should continue to pass since they already spawn
from test-seeded pids.

## What This Eliminates

Per module with `setup_all` and N tests:

| Process | Before | After |
|---|---|---|
| setup_all runner | Gets own track | Filtered |
| OnExitHandler (from setup_all) | Gets own track | Filtered |
| CaptureLog wrapper | Gets own track | Filtered |
| Other ExUnit infra spawns | Gets own track | Filtered |
| Test body spawns | Gets own track | Preserved |
| Setup callback spawns | Gets own track | Preserved |
| Grandchildren of test spawns | Gets own track | Preserved |
