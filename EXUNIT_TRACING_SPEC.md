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

| Function | Arity | Span type | Runs in |
|----------|-------|-----------|---------|
| `ExUnit.Runner.run/2` | 2 | suite | Runner process |
| `ExUnit.Runner.run_module/5` | 5 | module | Module process (spawned) |
| `ExUnit.Runner.run_setup_all/4` | 4 | setup_all | Module process |
| `ExUnit.Runner.exec_test_setup/2` | 2 | test_setup | Test process (spawned) |
| `ExUnit.Runner.exec_test/3` | 3 | test_body | Test process |

### Match specs

Each match spec requests `{:exception_trace}` (which subsumes `{:return_trace}` — it emits both `return_from` on normal return AND `exception_from` on exception). Identifying information is extracted via `{:message, ...}`.

**`run/2`** — no args needed, there's only one suite:
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`run_module/5`** — extract module name (arg 2):
```elixir
# run_module(config, module, async?, group, params)
[{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}]
```

Trace messages will carry the module atom (e.g. `MyApp.UserTest`).

**`run_setup_all/4`** — no args needed (correlate to module by pid):
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`exec_test_setup/2`** — no args needed (correlate to test by pid):
```elixir
[{:_, [], [{:exception_trace}]}]
```

**`exec_test/3`** — extract test struct (arg 1) to get module + test name:
```elixir
# exec_test(test, context) where test is %ExUnit.Test{module: m, name: n}
[{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}]
```

The message will be the `%ExUnit.Test{}` struct. Extract `.module` and `.name` from it when processing.

**Note on exec_test arity**: The lifecycle doc lists `exec_test/3` with signature `exec_test(module, test_name, context)` in one place and as a general "calls `apply(module, test_name, [context])`" in another. Verify actual arity and arg positions during implementation. The match spec must match the real function head.

---

## Trace Setup

In `init/1`:

```elixir
# 1. Enable call tracing on all existing and future processes.
#    self() (the formatter) is the tracer — messages come to our mailbox.
:erlang.trace(:all, true, [:call, :monotonic_timestamp, :set_on_spawn, :procs])

# 2. Set trace patterns (all :local since these are private fns)
:erlang.trace_pattern({ExUnit.Runner, :run, 2}, ms_suite, [:local])
:erlang.trace_pattern({ExUnit.Runner, :run_module, 5}, ms_module, [:local])
:erlang.trace_pattern({ExUnit.Runner, :run_setup_all, 4}, ms_setup_all, [:local])
:erlang.trace_pattern({ExUnit.Runner, :exec_test_setup, 2}, ms_test_setup, [:local])
:erlang.trace_pattern({ExUnit.Runner, :exec_test, 3}, ms_test_body, [:local])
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

### Other `:procs` messages (ignored)
```elixir
{:trace_ts, pid, :spawn, pid2, {m, f, args}, timestamp_ns}
{:trace_ts, pid, :link, pid2, timestamp_ns}
{:trace_ts, pid, :unlink, pid2, timestamp_ns}
# etc.
```

Filter in `handle_info`: only act on `:call`, `:return_from`, `:exception_from`, and `:exit`. Ignore everything else.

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

Perfetto uses **tracks** to place spans on horizontal lanes.

| Span type | Track strategy |
|-----------|---------------|
| **suite** | Single top-level track: `"Suite"` |
| **module** | One track per module process. Label: `inspect(module)`. Async modules get parallel tracks; sync modules get sequential tracks (reuse is fine). |
| **setup_all** | Child track under the module track |
| **test_setup, test_body** | Child track under the module track, one sub-track per test. Or: flatten setup + body onto a single test sub-track since they're sequential within a test process. |

Suggested Perfetto track hierarchy:

```
Track: "Suite"
  └─ suite span

Track: "MyApp.UserTest"              (one per module process)
  ├─ module span (full width)
  ├─ setup_all span
  ├─ Track: "test user creation"     (nested, one per test)
  │   ├─ setup span
  │   └─ test body span
  ├─ Track: "test user deletion"
  │   ├─ setup span
  │   └─ test body span
  ...
```

Use the **pid** as the track grouping key internally, then map to human-readable names in the Perfetto output.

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
     output_path: opts[:output_path] || "trace.perfetto"
   }
   ```
3. Return `{:ok, state}`.

### `handle_info({:trace_ts, ...}, state)`

Process trace messages as described in Span Construction. Match on the four message types we care about (`:call`, `:return_from`, `:exception_from`, `:exit`). Ignore all others (`:spawn`, `:link`, `:unlink`, `:register`, etc.) with a catch-all clause.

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

Use Perfetto's JSON trace event format (aka Chrome Trace Format). Each span becomes a pair of `B` (begin) and `E` (end) events, or a single `X` (complete) event:

```json
{"traceEvents": [
  {"ph": "X", "name": "MyApp.UserTest", "cat": "module",
   "ts": 0, "dur": 150000, "pid": 1, "tid": 1},
  {"ph": "X", "name": "setup_all", "cat": "setup_all",
   "ts": 100, "dur": 5000, "pid": 1, "tid": 1},
  {"ph": "X", "name": "test user creation", "cat": "test_body",
   "ts": 6000, "dur": 50000, "pid": 1, "tid": 2}
]}
```

Where:
- `ts` — start time in microseconds (relative to suite start)
- `dur` — duration in microseconds
- `pid` — mapped to Perfetto "process" (use for module grouping)
- `tid` — mapped to Perfetto "thread" (use for test-level sub-tracks)
- `cat` — span type, useful for filtering/coloring
- `name` — human-readable label

Alternatively, use Perfetto's native protobuf format (`perfetto.protos.Trace`) if the project already has protobuf support. The JSON format is simpler to start with and Perfetto UI accepts both.

---

## Edge Cases

1. **Skipped/excluded tests**: These emit `test_started`/`test_finished` formatter events but never spawn a test process, so no trace messages. They won't appear in the flamechart — this is correct (they had no execution time).

2. **`max_failures` short-circuit**: Remaining tests after max failures are skipped. Same as above — no trace messages, no spans. The module and suite spans will end normally.

3. **SIGQUIT**: The formatter receives `{:sigquit, ...}` instead of `suite_finished`. `terminate/2` still runs (EM.stop is called on SIGQUIT path). Open spans should be closed with the terminate-time timestamp.

4. **`setup_all?` is false**: When a module has no `setup_all` callbacks, `run_setup_all/4` may still be called but returns immediately, or may not be called at all. Either way: if it's called, a very short span appears (correct); if not called, no span (also correct).

5. **Modules with no tests after filtering**: `run_module/5` is still called, emits a module span with minimal content. Correct.

6. **Trace message ordering**: Trace messages from different processes may arrive out of order. This is fine — spans are constructed per-pid and assembled into the timeline by timestamp at output time, not by arrival order.

7. **The formatter's own process**: The formatter process will also match `:all` tracing. It won't call any `ExUnit.Runner` functions, so no spurious trace messages. But `:procs` events (spawn, exit) from unrelated processes will arrive in `handle_info` — filter them out (only act on `:exit` for pids that have open spans).

8. **Process killed by timeout**: When ExUnit times out a test, it uses `Process.exit(pid, :kill)`. A `:kill` signal cannot be trapped and bypasses all exception handling — neither `return_from` nor `exception_from` will fire. The `:procs` flag ensures we still get `{:trace_ts, pid, :exit, :killed, ts}` to close the span.

---

## Summary of Trace Flags and Patterns

```elixir
# Flags (on all processes)
:erlang.trace(:all, true, [:call, :monotonic_timestamp, :set_on_spawn, :procs])

# Patterns (all :local, all use exception_trace for exception coverage)
:erlang.trace_pattern({ExUnit.Runner, :run, 2},
  [{:_, [], [{:exception_trace}]}], [:local])

:erlang.trace_pattern({ExUnit.Runner, :run_module, 5},
  [{[:_, :"$1", :_, :_, :_], [], [{:exception_trace}, {:message, :"$1"}]}], [:local])

:erlang.trace_pattern({ExUnit.Runner, :run_setup_all, 4},
  [{:_, [], [{:exception_trace}]}], [:local])

:erlang.trace_pattern({ExUnit.Runner, :exec_test_setup, 2},
  [{:_, [], [{:exception_trace}]}], [:local])

:erlang.trace_pattern({ExUnit.Runner, :exec_test, 3},
  [{[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}], [:local])
```
