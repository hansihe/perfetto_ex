# ExUnit Test Lifecycle — Tracing Guide for Flamecharts

## Process Architecture

ExUnit uses three distinct process roles:

| Process | Role | Lifetime |
|---------|------|----------|
| **Runner** (main) | Orchestrates scheduling, receives `:DOWN` messages | Entire suite |
| **Module process** | Spawned per group of modules; runs `setup_all`, spawns tests sequentially | One module group |
| **Test process** | Spawned per individual test; runs `setup` + test + `on_exit` | One test |

Additionally, for `setup_all` with resources, a **setup_all process** is spawned that stays alive until all tests in the module complete (so resources like started processes or ETS tables survive across tests).

---

## Traceable Functions — Lifecycle Phases

### Suite Level

- `ExUnit.Runner.run/2` — entry point, suite start to finish
- `ExUnit.Runner.run_with_trap/2` — actual orchestration after signal trap setup
- `ExUnit.Runner.async_loop/4` — the core scheduling loop

### Module Level

- `ExUnit.Runner.run_module/5` — full module lifecycle (called inside a spawned process)
- `ExUnit.Runner.prepare_tests/4` — filter/shuffle tests, apply include/exclude tags
- `ExUnit.Runner.run_module_tests/4` — execute all tests for one module
- `ExUnit.Runner.run_setup_all/4` — runs `setup_all` callbacks (spawns a dedicated process)
- `ExUnit.Runner.exit_setup_all/2` — tears down the setup_all process

### Test Level

- `ExUnit.Runner.run_test/3` — single test: start event → spawn → wait → finish event
- `ExUnit.Runner.spawn_test/3` — spawn + await + on_exit for one test
- `ExUnit.Runner.spawn_test_monitor/4` — the actual `spawn_monitor` that creates the test process
- `ExUnit.Runner.exec_test_setup/2` — calls `module.__ex_unit__(:setup, context)`
- `ExUnit.Runner.exec_test/3` — calls `apply(module, test_name, [context])`

### Cleanup

- `ExUnit.Runner.exec_on_exit/3` — runs `on_exit` callbacks (via `ExUnit.OnExitHandler.run/2`)
- `ExUnit.OnExitHandler.run/2` — worth tracing directly for on_exit duration

---

## Process Spawning — What Runs Where

### Module Process (spawned via `spawn_modules/4`)

```
Runner process
  └─ spawn_monitor(fn ->
       Enum.each(modules, fn {module, params} ->
         run_module(config, module, async?, group, params)
       end)
     end)
```

For **async** modules, multiple module processes can run concurrently (up to `max_cases`). For **sync** modules, exactly one runs at a time.

Each module process runs sequentially through its tests — tests within a module are **never** concurrent with each other.

### setup_all Process (spawned inside `run_setup_all/4`)

```
Module process
  └─ spawn_monitor(fn ->
       ExUnit.OnExitHandler.register(self())
       module.__ex_unit__(:setup_all, context)
       # stays alive until told to exit
       receive do {parent, :exit} -> :ok end
     end)
```

This process is **kept alive** after `setup_all` returns so that any resources it owns (linked processes, ETS tables, etc.) persist for the duration of all tests. It is explicitly killed via `exit_setup_all/2` after all tests complete, and then its `on_exit` callbacks run.

If `setup_all?` is `false` on the module, no process is spawned — the callback runs directly in the module process.

### Test Process (spawned inside `spawn_test_monitor/4`)

```
Module process
  └─ spawn_monitor(fn ->
       ExUnit.OnExitHandler.register(self())
       generate_test_seed(...)
       capture_log (optional wrapper)
         maybe_create_tmp_dir(...)
         exec_test_setup(...)     # module.__ex_unit__(:setup, context)
         exec_test(...)           # apply(module, test_name, [context])
       send(parent, {:test_finished, test})
       exit(:shutdown)
     end)
```

The test process exits with `:shutdown` immediately after sending its result. The module process then calls `exec_on_exit/3` on the dead test process's PID (the on_exit handler stores callbacks by PID and runs them in the caller — the module process — not the test process).

---

## Lifecycle Timeline

### Per-Module Sequence

```
Module Process spawned
│
├─ EM.module_started
├─ prepare_tests (shuffle, filter, include/exclude)
├─ Emit events for excluded/skipped tests immediately
│
├─ run_setup_all ─────────────────────────────┐
│   ├─ Spawn setup_all process                │
│   ├─ setup_all process: run callbacks       │
│   ├─ setup_all process: STAYS ALIVE ────────┤──── resource lifetime
│   │                                         │
│   ├─ run_tests (sequential loop)            │
│   │   ├─ Test 1                             │
│   │   │   ├─ EM.test_started                │
│   │   │   ├─ spawn test process             │
│   │   │   │   ├─ setup callbacks            │
│   │   │   │   ├─ test function              │
│   │   │   │   └─ exit(:shutdown)            │
│   │   │   ├─ receive result or timeout      │
│   │   │   ├─ exec_on_exit (in module proc)  │
│   │   │   ├─ EM.test_finished               │
│   │   │   └─ check max_failures             │
│   │   ├─ Test 2 ...                         │
│   │   └─ Test N ...                         │
│   │                                         │
│   ├─ exit_setup_all (kill setup_all proc) ──┘
│   └─ exec_on_exit for setup_all
│
├─ EM.module_finished
└─ Module Process exits
```

### Key Timing Points for Flamechart

For each **test**, capture:
1. Test process spawn time
2. `setup` duration (inside test process)
3. Test function duration (inside test process)
4. Test process death → `on_exit` duration (runs in module process)
5. Total wall time from `test_started` to `test_finished`

For each **module**, capture:
1. Module process spawn time
2. `setup_all` duration
3. Aggregate test execution time
4. `setup_all` on_exit duration
5. Total wall time from `module_started` to `module_finished`

---

## Sync vs Async Behavioral Differences

### Async Modules

- Grouped by `ExUnit.Server.take_async_modules/1` — returns groups that can safely run in parallel.
- Multiple module processes run concurrently, up to `max_cases` slots.
- Each group may contain multiple modules that share a common `group` (these run sequentially within their group's process, but the group itself runs in parallel with others).
- The runner's `async_loop` continuously polls for available slots and spawns more module processes as previous ones finish.

### Sync Modules

- Only start **after all async modules have completed** (the runner waits for all async `running` refs to drain).
- Each sync module pair is spawned one at a time — the runner blocks (`wait_until_available`) before spawning the next.
- Spawned with `async?=false`, so concurrency is always 1 for sync modules.

### Scheduling Flow

```
async_loop:
  while slots available AND async modules remain:
    spawn async module groups (fill up to max_cases)
    wait for any to complete, freeing slots

  when no more async modules:
    wait for ALL running async to finish     ← async_stop_time captured here
    run sync modules one-by-one sequentially
```

The `async_stop_time` is captured at the boundary — this is the point where async execution ends and sync begins. This is a natural divider for a flamechart.

---

## Timeout Handling

- When `trace: true` is set, **all timeouts become `:infinity`** — important for tracing!
- Otherwise, timeout comes from `test.tags.timeout` or `config.timeout` (default 60s).
- On timeout, the runner captures the test process's current stacktrace via `Process.info(pid, :current_stacktrace)`, then kills it with `Process.exit(pid, :kill)`.
- Edge case: if the process dies between the timeout and the `Process.info` call (`nil` return), it re-enters `receive_test_reply` to pick up the `:DOWN` message.

---

## Recommended Trace Points for Flamechart

### BEAM Tracing Targets

For a useful flamechart, trace these `{module, function, arity}` pairs with `:erlang.trace_pattern` and measure call/return times:

**Structural (span boundaries):**
- `{ExUnit.Runner, :run_module, 5}` — module span
- `{ExUnit.Runner, :run_setup_all, 4}` — setup_all span
- `{ExUnit.Runner, :run_test, 3}` — test span
- `{ExUnit.Runner, :exec_on_exit, 3}` — on_exit span

**Inner detail (within test process):**
- `{ExUnit.Runner, :exec_test_setup, 2}` — setup phase
- `{ExUnit.Runner, :exec_test, 3}` — test execution phase

**Process lifecycle:**
- `{ExUnit.Runner, :spawn_test_monitor, 4}` — test process creation
- `{ExUnit.Runner, :spawn_modules, 4}` — module process creation
- `{ExUnit.Runner, :wait_until_available, 2}` — idle/waiting time

**Scheduling:**
- `{ExUnit.Runner, :async_loop, 4}` — overall scheduling decisions
- `{ExUnit.Server, :take_async_modules, 1}` — async batch selection
- `{ExUnit.Server, :take_sync_modules, 0}` — sync batch selection

### Event Manager as Instrumentation Points

Rather than (or in addition to) BEAM tracing, you can add a custom formatter via `ExUnit.configure(formatters: [YourTracer])`. The `ExUnit.Formatter` callbacks give you structured lifecycle events:

- `suite_started` / `suite_finished` (with timing in `times_us`)
- `module_started` / `module_finished`
- `test_started` / `test_finished`
- Each test carries `%ExUnit.Test{time: microseconds}` for the test function duration

This approach gives you the **logical** lifecycle but not the per-phase breakdown (setup vs test vs on_exit) or waiting/idle time.

### Correlating Processes

Use `Process.info(pid, :dictionary)` and look for the `ExUnit.Runner` key (`@current_key`). The runner stores either the current `%ExUnit.TestModule{}` or `%ExUnit.Test{}` in the process dictionary — this is how `sigquit` reports what's running. You can use the same mechanism to label spans in your flamechart by reading process dictionaries from traced PIDs.

---

## EventManager & Formatter Integration

### Architecture

The EventManager is a tuple of `{supervisor_pid, gen_event_pid}`:

- **`gen_event_pid`**: Legacy `:gen_event` process for deprecated GenEvent handlers.
- **`supervisor_pid`**: A `DynamicSupervisor` that hosts formatter GenServers as temporary children.

Modern formatters are GenServers started as children of this supervisor. They receive all lifecycle events as `GenServer.cast/2` messages.

### Formatter Startup

Formatters are added during `configure/4`, which runs **synchronously before any tests start**:

```
run_with_trap/2
  ├─ EM.start_link()                          # supervisor + gen_event started
  ├─ EM.add_handler(manager, RunnerStats)     # stats handler always first
  ├─ configure/4
  │   └─ Enum.each(formatters, &EM.add_handler(...))  # your formatter started here
  ├─ EM.suite_started(manager, opts)          # first event your formatter receives
  └─ async_loop(...)                          # tests begin
```

`add_handler/3` calls `DynamicSupervisor.start_child/2`, which is **synchronous** — it calls `GenServer.start_link(handler, opts)` and waits for `init/1` to return. So yes, **the entire suite blocks until your formatter's `init/1` completes**. Your formatter is guaranteed to be running before `suite_started` is emitted.

### Event Delivery

All events are delivered via `GenServer.cast/2`:

```elixir
defp notify({sup, event}, msg) do
  :gen_event.notify(event, msg)
  for {_, pid, _, _} <- Supervisor.which_children(sup) do
    GenServer.cast(pid, msg)
  end
  :ok
end
```

Key implications:

- **Casts are fire-and-forget.** The runner does **not** wait for your formatter to process an event before continuing. Tests proceed immediately after the cast is sent.
- **Events can queue up.** If your formatter does expensive work (disk I/O, network calls), events will accumulate in its mailbox. The runner will not slow down to match your processing speed.
- **Ordering is guaranteed per-formatter** (single process mailbox), but your formatter may be processing `test_started` for test N while the runner is already in `test_finished` for test N+1.
- **All formatters receive all events** — there's no filtering. Every formatter gets `suite_started`, `module_started`, `test_started`, `test_finished`, `module_finished`, `suite_finished`, `max_failures_reached`, and `sigquit`.

### Event Sequence (Complete)

```
{:suite_started, opts}
│
├─ {:module_started, %ExUnit.TestModule{}}
│   ├─ {:test_started, %ExUnit.Test{}}
│   ├─ {:test_finished, %ExUnit.Test{}}      # .time has microseconds, .state has result
│   ├─ {:test_started, ...}                   # excluded/skipped tests also get start+finish
│   ├─ {:test_finished, ...}
│   └─ ...
├─ {:module_finished, %ExUnit.TestModule{}}   # .tests has all tests with final states
│
├─ {:module_started, ...}                     # next module
│   └─ ...
├─ {:module_finished, ...}
│
├─ :max_failures_reached                      # optional, only if max_failures triggered
│
├─ {:suite_finished, %{async: us, load: us, run: us}}
│
└─ {:sigquit, [current_tests]}               # only on SIGQUIT, replaces normal shutdown
```

Note: `{:case_started, ...}` and `{:case_finished, ...}` are also sent (legacy, will be removed in v2.0). These are the same data with the struct changed to `ExUnit.TestCase`.

### Formatter Shutdown

Shutdown happens in `EM.stop/1`:

```elixir
def stop({sup, event}) do
  for {_, pid, _, _} <- DynamicSupervisor.which_children(sup) do
    GenServer.stop(pid, :normal, @timeout)    # @timeout = :infinity
  end
  DynamicSupervisor.stop(sup)
  :gen_event.stop(event)
end
```

**This is synchronous and blocks with infinite timeout.** Each formatter is stopped one at a time via `GenServer.stop(pid, :normal, :infinity)`, which:

1. Sends a `:normal` stop request to the GenServer
2. Waits (forever) for the process to terminate
3. The GenServer will process **all remaining messages in its mailbox** before `terminate/2` is called

This means:

- **The suite blocks until your formatter has processed every queued event and terminated.** This is your flush guarantee — by the time `EM.stop` returns, all events have been handled.
- If your formatter hangs in `handle_cast` or `terminate`, the **entire suite hangs forever** (infinite timeout).
- `suite_finished` is the **last event cast before `stop`**. Your formatter will see it, process it, and then receive the stop signal.

### Shutdown Sequence in Context

```
async_loop completes (all tests done)
│
├─ EM.max_failures_reached(manager)           # if applicable
├─ EM.suite_finished(manager, times_us)       # cast — non-blocking
│
├─ ExUnit.RunnerStats.stats(stats_pid)        # synchronous call to stats handler
├─ EM.stop(manager)                           # BLOCKS here until all formatters drain & terminate
│
├─ after_suite callbacks run                  # only after EM.stop returns
└─ return {stats, modules_to_restore}
```

### SIGQUIT Is Special

On SIGQUIT, the normal shutdown is bypassed:

1. All running test/module processes are killed
2. `EM.sigquit(manager, current)` is cast with currently-running test info
3. `EM.stop(manager)` is called — **same synchronous drain as above**
4. The runner then replies to the signal handler and sleeps forever (VM shutdown expected)

Your formatter receives `{:sigquit, current_tests}` instead of `suite_finished`. You will **not** receive `suite_finished` on SIGQUIT. Design your `handle_cast` to treat `sigquit` as an alternative terminal event.

### Practical Implications for a Tracing Formatter

**What you can rely on:**
- `init/1` completes before any events arrive
- Events arrive in causal order (module_started before its test_started, etc.)
- All events will be processed before `terminate/2` is called (infinite timeout drain)
- `suite_finished` contains `%{async: us, load: us, run: us}` timing data

**What you cannot rely on:**
- Events being processed "live" — you may be behind the actual execution by many events
- Timestamps on events being the moment you process them — use `%ExUnit.Test{}.time` or embed your own timestamps in `handle_cast` arrival time
- `suite_finished` always arriving — SIGQUIT skips it

**Recommended `init/1` pattern:**
```elixir
def init(opts) do
  {:ok, %{
    start_time: System.monotonic_time(),
    events: [],       # or write to ETS/file
    # ... your state
  }}
end
```

**Recommended `terminate/2` pattern:**
```elixir
def terminate(_reason, state) do
  # This is your guaranteed flush point.
  # Write flamechart data to disk here.
  # All events have been processed.
  write_flamechart(state)
  :ok
end
```

**Timing accuracy:** Since casts are async, `System.monotonic_time()` inside your `handle_cast` gives you *when you received the event*, not *when it happened*. For actual test execution time, use `%ExUnit.Test{}.time` (microseconds of the test function). For wall-clock span timing, you'd need to add timestamps at the trace point (BEAM tracing) rather than at the formatter.

---



- **Concurrency lanes**: Async modules need separate horizontal lanes (one per module process). Sync modules can share a single lane since they're sequential.
- **Nesting**: Suite → Module → Test is a clean hierarchy. Within a test, the phases are: spawn → setup → test_fn → (process dies) → on_exit. Note on_exit runs in the *parent* process, not the test process — it should appear as a child span of the module, not the test.
- **Idle time**: The gap between tests within a module is `on_exit` time plus overhead. The gap between modules in sync mode is pure sequential overhead.
- **`setup_all` resource lifetime**: The setup_all process's lifetime spans from before the first test to after the last test — visualizing this as a background bar helps show resource scope.
- **max_failures short-circuit**: When max failures is reached, remaining tests are skipped (emitted as started+finished with no execution). These should appear as zero-width markers, not spans.
