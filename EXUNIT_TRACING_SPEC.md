# ExUnit Suite Tracing — Implementation Spec

## Overview

Trace ExUnit test suite execution using BEAM tracing to produce a Perfetto-format flamechart. All timing data comes from `:erlang.trace` monotonic timestamps (nanosecond integers), ensuring a single consistent timebase with no conversion needed. Collection infrastructure is an ExUnit formatter GenServer, used purely as a trace message receiver with guaranteed flush on suite shutdown.

---

## Architecture

```
ExUnit Runner process
  │
  ├─ starts Formatter GenServer (via EM.add_handler)
  │     │
  │     ├─ init/1: sets up BEAM trace patterns, self() becomes tracer
  │     ├─ handle_info/2: receives {:trace_ts, ...} messages, builds spans
  │     ├─ handle_cast/2: receives formatter events (ignored or minimal use)
  │     └─ terminate/2: stops tracing, writes Perfetto trace file
  │
  ├─ spawns module processes (traced via :set_on_spawn)
  │     └─ spawn test processes (also traced via :set_on_spawn)
  │
  └─ EM.stop/1: GenServer.stop(formatter, :normal, :infinity)
       → drains all remaining trace messages from mailbox
       → calls terminate/2
       → trace file is complete
```

---

## Trace Targets

### Functions to trace

All are private functions — require `:local` flag on `trace_pattern`.

| Function | Arities | Span type | Runs in |
|----------|---------|-----------|---------|
| `ExUnit.Runner.run` | 2 | suite | Runner process |
| `ExUnit.Runner.run_module` | 2, 3, 4, 5 | module | Module process (spawned) |
| `ExUnit.Runner.run_setup_all` | 2, 4 | setup_all | Module process |
| `ExUnit.Runner.exec_test_setup` | 2 | test_setup | Test process (spawned) |
| `ExUnit.Runner.exec_test` | 2 | test_body | Test process |

**Note on arity variance across Elixir versions:** The arity of `run_module` and `run_setup_all` varies across Elixir versions (e.g. Elixir 1.16.x uses `run_module/2`, while 1.17+ may use arities 3–5). The implementation calls `trace_pattern` for each known arity and checks the return value — 0 means the function doesn't exist at that arity in the current version, which is silently skipped. At least one `run_module` arity should match in any supported version.

### Match specs

Each match spec requests `{:exception_trace}` (which subsumes `{:return_trace}` — it emits both `return_from` on normal return AND `exception_from` on exception). Identifying information is extracted via `{:message, ...}`.

**`run/2`** — no args needed, there's only one suite:
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`run_module`** — extract module name (arg 2, all arities):
```elixir
# arity 2: run_module(config, module)
[{[:_, :"$1"], [], [{:exception_trace}, {:message, :"$1"}]}]
# arity 3: run_module(config, module, tests)
[{[:_, :"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
# arity 4: run_module(config, module, async?, params)
[{[:_, :"$1", :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
# arity 5: run_module(config, module, async?, group, params)
[{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
```

Trace messages will carry the module atom (e.g. `MyApp.UserTest`). Each arity is tried via `trace_pattern`; those returning 0 (not found) are silently skipped.

**`run_setup_all`** (arities 2 and 4) — no args needed (correlate to module by pid):
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`exec_test_setup/2`** — no args needed (correlate to test by pid):
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`exec_test/2`** — extract test struct (arg 1) to get module + test name:
```elixir
# exec_test(test, context) where test is %ExUnit.Test{module: m, name: n}
[{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
```

The message will be the `%ExUnit.Test{}` struct. Extract `.module` and `.name` from it when processing.

---

## Trace Setup

In `init/1`:

```elixir
# 1. Enable call tracing on all existing and future processes.
#    self() (the formatter) is the tracer — messages come to our mailbox.
:erlang.trace(:all, true, [:call, :monotonic_timestamp, :set_on_spawn, :procs])

# 2. Set trace patterns (all :local since these are private fns)
#    Try all known arities; trace_pattern returns 0 for non-existent arities.
:erlang.trace_pattern({ExUnit.Runner, :run, 2}, ms_suite, [:local])
# run_module: try arities 2, 3, 4, 5
:erlang.trace_pattern({ExUnit.Runner, :run_module, arity}, ms_module, [:local])
# run_setup_all: try arities 2, 4
:erlang.trace_pattern({ExUnit.Runner, :run_setup_all, arity}, ms_setup_all, [:local])
:erlang.trace_pattern({ExUnit.Runner, :exec_test_setup, 2}, ms_test_setup, [:local])
:erlang.trace_pattern({ExUnit.Runner, :exec_test, 2}, ms_test_body, [:local])
```

### Trace flags explained

- **`:call`** — enables call tracing; actual functions are selected via `trace_pattern`.
- **`:monotonic_timestamp`** — appends `erlang:monotonic_time(nanosecond)` as the last element of every trace message. Uses `trace_ts` as the first tuple element. This is a bare integer (nanoseconds), not a tuple — no conversion needed. Monotonic time cannot go backwards, even across cores.
- **`:set_on_spawn`** — critical: module processes and test processes are spawned dynamically. This flag ensures tracing propagates to all child processes (and their children) without needing to trace them individually. The flag itself is inherited.
- **`:procs`** — generates process lifecycle messages (`spawn`, `exit`, `link`, etc.). We only care about `:exit` — used as a safety net to close spans when a process is killed externally (e.g. timeout via `Process.exit(pid, :kill)`, which bypasses exception handling and won't fire `exception_from`).

---

## Trace Messages

With the above setup, the formatter receives these `handle_info` messages. Because `:monotonic_timestamp` is set, all messages use the `trace_ts` tag and have a nanosecond integer appended as the final element. When a `{:message, value}` match spec action is present, the message value is inserted before the timestamp.

### Call entry (with message)
```elixir
{:trace_ts, pid, :call, {mod, fun, arity}, message, timestamp_ns}
```

### Call entry (without message)
```elixir
{:trace_ts, pid, :call, {mod, fun, arity}, timestamp_ns}
```

### Normal return
```elixir
{:trace_ts, pid, :return_from, {mod, fun, arity}, return_value, timestamp_ns}
```

### Exception (from `{:exception_trace}` match spec action)
```elixir
{:trace_ts, pid, :exception_from, {mod, fun, arity}, {class, value}, timestamp_ns}
```

Where `class` is `:error`, `:exit`, or `:throw`. This fires when the function exits via an unhandled exception — covers test assertion failures, setup crashes, etc.

### Process exit (from `:procs` flag)
```elixir
{:trace_ts, pid, :exit, reason, timestamp_ns}
```

### Process spawn (from `:procs` flag)
```elixir
{:trace_ts, pid, :spawn, pid2, {m, f, args}, timestamp_ns}
```

Used to detect async process spawns from tests. If `pid` has an open test span, record the spawn for instant event + flow arrow emission.

### Other `:procs` messages (ignored)
```elixir
{:trace_ts, pid, :link, pid2, timestamp_ns}
{:trace_ts, pid, :unlink, pid2, timestamp_ns}
# etc.
```

Filter in `handle_info`: only act on `:call`, `:return_from`, `:exception_from`, `:exit`, and `:spawn`. Ignore everything else.

### Timestamp format

`timestamp_ns` is an integer: the return value of `erlang:monotonic_time(nanosecond)`. It may be negative (monotonic time's epoch is VM start, but the value itself can be negative). This is fine — only differences between timestamps matter.

---

## Span Construction

### Data structure

```elixir
%Span{
  type: :suite | :module | :setup_all | :test_setup | :test_body,
  pid: pid(),
  start_ts: integer(),       # monotonic nanoseconds from trace
  end_ts: integer() | nil,   # nil while open
  label: String.t(),         # human-readable name for the span
  track: term(),             # grouping key for flamechart lanes (see Track Assignment)
  parent_track: term() | nil # for nesting
}
```

### Building spans from trace messages

Maintain a map of **open spans** keyed by `{pid, span_type}`:

**On `:call`:**
1. Extract label from the message:
   - `:suite` → `"Suite"`
   - `:module` → `inspect(module_name)` from message
   - `:setup_all` → `"setup_all"` (label with parent module's name for context)
   - `:test_setup` → `"setup"`
   - `:test_body` → `"test #{inspect(test.name)}"` from message
2. Create a `Span` with `start_ts` from trace timestamp, `end_ts: nil`, store in open spans.
3. For `:module` calls, also record `{pid => module_name}` in a pid→module lookup (needed to label setup_all and to assign test names to test_setup).

**On `:return_from`:**
1. Look up the open span by `{pid, span_type}` (derive `span_type` from the `{mod, fun, arity}` tuple).
2. Set `end_ts` from trace timestamp.
3. Move span to completed list.

**On `:exception_from`:**
Same as `:return_from` — close the span. The span ended at this timestamp regardless of whether the function returned normally or raised. Optionally record the exception class/value as span metadata for debugging.

**On `:exit`:**
Safety net for process kills (`:kill` signal bypasses exception handling). Look up ALL open spans for this pid, close them with the exit timestamp. This handles:
- Test process killed by timeout (`Process.exit(pid, :kill)`)
- Any other external kill signal

### Span closing priority

A span can be closed by whichever arrives first:
1. `:return_from` — normal return
2. `:exception_from` — exception propagated through the function
3. `:exit` — process died (kill signal, or exception that wasn't caught by any traced function)

Once a span is closed (moved to completed), ignore duplicate close signals for the same `{pid, span_type}`.

### Correlating test_setup to its test

`exec_test_setup/2` has no message with the test name. But it runs in the same pid as `exec_test/3`, and always completes before `exec_test` starts. So:

- When `exec_test`'s `:call` arrives with the test struct message, look up the already-completed `test_setup` span for the same pid and retroactively label it (e.g. `"setup (test_name)"`), or simply leave it as `"setup"` since the nesting in the flamechart makes the association clear.

### Correlating setup_all to its module

`run_setup_all/4` runs in the module process — same pid as `run_module/5`. Use the pid→module lookup from the `run_module` call to label the setup_all span.

---

## Track Assignment (Flamechart Lanes)

Perfetto uses **tracks** to place spans on horizontal lanes. When multiple `TrackDescriptor` packets share the same `name` but have different `uuid`s, Perfetto creates independent nesting contexts within a single UI lane. We exploit this for dense visualization.

| Span type | Track strategy |
|-----------|---------------|
| **suite** | Single track: name `"Suite"`, one UUID. |
| **module** | All modules share the track name `"Modules"`. Each module gets its own UUID. Spans within a module (setup_all, test_setup, test_body) nest within that module's track context. Since tests run sequentially within a module, nesting is strict. Async modules overlap in time on the same lane; sync modules are sequential. |
| **setup_all** | Span on the module's track (same UUID), nested inside the module span. |
| **test_setup, test_body** | Spans on the module's track (same UUID), nested inside the module span. Setup and body are sequential within a test process, so they sit side-by-side under the module span. |
| **spawned process** | All spawned processes share the track name `"Spawned Processes"`. Each process gets its own UUID. |

### Spawn tracking

When a test spawns a process (detected via `:spawn` trace messages where the parent pid has an open test span):

1. Emit an **instant event** on the test's module track at the spawn timestamp.
2. Create a new track for the spawned process (name: `"Spawned Processes"`, unique UUID).
3. Emit a **flow arrow** from the spawn instant event to the root span on the spawned process's track, using matching `flow_ids`.

Suggested Perfetto track hierarchy:

```
Track: "Suite"  (single UUID)
  └─ suite span

Track: "Modules"  (shared name, one UUID per module — dense single lane)
  ├─ [uuid A] MyApp.UserTest         (module span, full width)
  │   ├─ setup_all span
  │   ├─ test setup "user creation"
  │   ├─ test body "user creation"
  │   ├─ ⚡ instant: spawn Task       (with flow_id → spawned process)
  │   ├─ test setup "user deletion"
  │   └─ test body "user deletion"
  ├─ [uuid B] MyApp.OrderTest
  │   ├─ setup_all span
  │   ├─ test setup "checkout"
  │   └─ test body "checkout"
  ...

Track: "Spawned Processes"  (shared name, one UUID per process)
  ├─ [uuid C] Task<0.456.0>          (root span, flow_id ← spawn instant)
  ├─ [uuid D] GenServer<0.789.0>
  ...
```

Use the **pid** as the track grouping key internally, then map to human-readable names and UUIDs in the Perfetto output.

---

## Timestamp Conversion

Trace timestamps (with `:monotonic_timestamp` flag) are integers in nanoseconds from `erlang:monotonic_time(nanosecond)`.

Perfetto expects microseconds. Convert at output time:

```elixir
defp ns_to_us(timestamp_ns) do
  div(timestamp_ns, 1_000)
end
```

Store a `base_ts` (the first timestamp seen, from the suite `:call`) and subtract it from all subsequent timestamps to get relative microseconds from suite start. Perfetto works with both absolute and relative timestamps, but relative keeps numbers small and avoids issues with monotonic time's arbitrary epoch.

---

## Formatter GenServer Callbacks

### `init/1`

1. Set up trace patterns (as described in Trace Setup).
2. Initialize state:
   ```elixir
   %{
     base_ts: nil,
     open_spans: %{},          # {pid, span_type} => Span
     completed_spans: [],       # [Span]
     pid_to_module: %{},        # pid => module_name
     pid_to_test: %{},          # pid => test_name (for spawn tracking)
     spawns: [],                # [{parent_pid, child_pid, timestamp, flow_id}]
     next_flow_id: 1,           # monotonic counter for flow IDs
     output_path: opts[:output_path] || "trace.perfetto"
   }
   ```
3. Return `{:ok, state}`.

### `handle_info({:trace_ts, ...}, state)`

Process trace messages as described in Span Construction. Match on the five message types we care about (`:call`, `:return_from`, `:exception_from`, `:exit`, `:spawn`). Ignore all others (`:link`, `:unlink`, `:register`, etc.) with a catch-all clause.

For `:spawn` messages: if the parent pid has an open test span, record the spawn (parent pid, child pid, timestamp) for later emission as an instant event + flow arrow + spawned process track.

### `handle_cast(_, state)`

Ignore all formatter events. Return `{:noreply, state}`.

Optionally, handle `{:suite_finished, times_us}` to capture ExUnit's own load/async/run timing breakdown as metadata in the trace file.

### `terminate/2`

1. Disable tracing:
   ```elixir
   :erlang.trace(:all, false, [:call, :monotonic_timestamp, :set_on_spawn, :procs])
   ```
2. Clear trace patterns:
   ```elixir
   :erlang.trace_pattern({ExUnit.Runner, :_, :_}, false, [:local])
   ```
3. Close any remaining open spans (shouldn't happen in normal flow, but defensive).
4. Convert `completed_spans` to Perfetto format.
5. Write to `output_path`.

---

## Perfetto Output Format

Use the native Perfetto protobuf format via the existing `Perfetto` module API (`Perfetto.encode/1`, `Perfetto.describe_slice_track/3`, `Perfetto.begin_slice/3`, `Perfetto.end_slice/3`, `Perfetto.instant/3`).

### Track descriptors

Emit `TrackDescriptor` packets for:

1. **Suite track**: `Perfetto.describe_slice_track(suite_uuid, "Suite")`
2. **Module tracks**: `Perfetto.describe_slice_track(module_uuid, "Modules")` — one per module, all sharing the name `"Modules"`
3. **Spawned process tracks**: `Perfetto.describe_slice_track(proc_uuid, "Spawned Processes")` — one per spawned process

### Spans

Each completed span becomes a `begin_slice` / `end_slice` pair on the appropriate track UUID:

```elixir
Perfetto.begin_slice(track_uuid, start_ts_us, name: label)
Perfetto.end_slice(track_uuid, end_ts_us)
```

### Spawn instants and flows

For each recorded spawn:

```elixir
# Instant on the module track where the spawn occurred
Perfetto.instant(module_track_uuid, spawn_ts_us,
  name: "spawn #{inspect(child_pid)}",
  flow_ids: [flow_id])

# Root span on the spawned process track, with terminating flow
Perfetto.begin_slice(spawned_proc_uuid, spawn_ts_us,
  name: "#{inspect(child_pid)}",
  terminating_flow_ids: [flow_id])
```

### Timestamps

All timestamps are converted from monotonic nanoseconds to relative microseconds at output time (see Timestamp Conversion).

---

## Edge Cases

1. **Skipped/excluded tests**: These emit `test_started`/`test_finished` formatter events but never spawn a test process, so no trace messages. They won't appear in the flamechart — this is correct (they had no execution time).

2. **`max_failures` short-circuit**: Remaining tests after max failures are skipped. Same as above — no trace messages, no spans. The module and suite spans will end normally.

3. **SIGQUIT**: The formatter receives `{:sigquit, ...}` instead of `suite_finished`. `terminate/2` still runs (EM.stop is called on SIGQUIT path). Open spans should be closed with the terminate-time timestamp.

4. **`setup_all?` is false**: When a module has no `setup_all` callbacks, `run_setup_all/4` may still be called but returns immediately, or may not be called at all. Either way: if it's called, a very short span appears (correct); if not called, no span (also correct).

5. **Modules with no tests after filtering**: `run_module/5` is still called, emits a module span with minimal content. Correct.

6. **Trace message ordering**: Trace messages from different processes may arrive out of order. This is fine — spans are constructed per-pid and assembled into the timeline by timestamp at output time, not by arrival order.

7. **The formatter's own process**: The formatter process will also match `:all` tracing. It won't call any `ExUnit.Runner` functions, so no spurious trace messages. But `:procs` events (spawn, exit) from unrelated processes will arrive in `handle_info` — filter them out (only act on `:exit` for pids that have open spans, and only act on `:spawn` where the parent pid has an open test span).

8. **Process killed by timeout**: When ExUnit times out a test, it uses `Process.exit(pid, :kill)`. A `:kill` signal cannot be trapped and bypasses all exception handling — neither `return_from` nor `exception_from` will fire. The `:procs` flag ensures we still get `{:trace_ts, pid, :exit, :killed, ts}` to close the span.

---

## Summary of Trace Flags and Patterns

```elixir
# Flags (on all processes)
:erlang.trace(:all, true, [:call, :monotonic_timestamp, :set_on_spawn, :procs])

# Patterns (all :local, all use exception_trace for exception coverage)
# Each arity is tried; 0 return = not found in this Elixir version, silently skipped.
:erlang.trace_pattern({ExUnit.Runner, :run, 2},
  [{:_, [], [{:exception_trace}]}], [:local])

# run_module — try arities 2, 3, 4, 5
for {arity, ms} <- [
  {2, [{[:_, :"$1"], [], [{:exception_trace}, {:message, :"$1"}]}]},
  {3, [{[:_, :"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]},
  {4, [{[:_, :"$1", :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]},
  {5, [{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]}
] do
  :erlang.trace_pattern({ExUnit.Runner, :run_module, arity}, ms, [:local])
end

# run_setup_all — try arities 2, 4
for arity <- [2, 4] do
  :erlang.trace_pattern({ExUnit.Runner, :run_setup_all, arity},
    [{:_, [], [{:exception_trace}]}], [:local])
end

:erlang.trace_pattern({ExUnit.Runner, :exec_test_setup, 2},
  [{:_, [], [{:exception_trace}]}], [:local])

:erlang.trace_pattern({ExUnit.Runner, :exec_test, 2},
  [{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}], [:local])
```
