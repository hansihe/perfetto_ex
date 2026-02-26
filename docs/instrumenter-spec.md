# Instrumenter Spec

## Overview

Instrumenters are modules implementing `Perfetto.Instrumenter` that extend the ExUnit trace writer with domain-specific instrumentation. They hook into the existing `:erlang.trace` pipeline — declaring what functions to trace (with full match spec control) and how to extract meaningful names and annotations from the captured data.

Instrumenter events flow through the exact same pipeline as existing user trace calls: ProcessTracker → call_stacks → completed_traces → module flush → Perfetto packets. No new data paths, no new flush logic, no ProcessTracker changes.

## Behaviour

```elixir
defmodule Perfetto.Instrumenter do
  @type annotations :: map() | keyword()

  @doc """
  Return trace specifications: a list of `{mfa, match_spec}` tuples.

  The match spec controls:
  - Which calls are traced (guard conditions)
  - What data is extracted and sent as the trace message
  - Whether stacktraces are captured (`{:message, {:current_stacktrace, N}}`)

  Must include `{:exception_trace}` in the match spec body for
  proper return/exception tracking.

  Example — trace Ecto.Adapters.SQL.query!/4, extracting only the
  query string and params (no stacktrace):

      match_spec = [
        {[:"$1", :"$2", :"$3", :"$4"], [],
         [{:exception_trace}, {:message, {{:"$2", :"$3"}}}]}
      ]

      [{{Ecto.Adapters.SQL, :query!, 4}, match_spec}]
  """
  @callback trace_specs() :: [{{module(), atom(), arity()}, :erlang.match_spec()}]

  @doc """
  Extract a span name and debug annotations from a traced call.

  `mfa` contains the actual arguments (not arity) from the :call trace event.
  `message` is whatever the match spec's `{:message, ...}` produced.

  Return `{name, annotations}` or `:skip` to ignore this particular call.
  """
  @callback on_call(mfa :: {module(), atom(), list()}, message :: term()) ::
              {name :: String.t(), annotations()} | :skip

  @doc """
  Optionally extract annotations from the return value.
  Called on :return_from trace events. Added to the end_slice debug annotations.
  Return a map/keyword of annotations, or nil to add nothing.
  """
  @callback on_return(mfa :: {module(), atom(), arity()}, return_value :: term()) ::
              annotations() | nil

  @optional_callbacks [on_return: 2]
end
```

## Configuration

```elixir
# config/test.exs
config :perfetto, Perfetto.ExUnitFormatter,
  instrumenters: [
    Perfetto.Instrumenter.Ecto,
    Perfetto.Instrumenter.Absinthe
  ]
```

Or via environment variable:

```
PERFETTO_INSTRUMENTERS=ecto,absinthe
```

Instrumenters ship inside perfetto_ex with compile-time guards for optional deps.

## Example: Ecto Instrumenter

```elixir
defmodule Perfetto.Instrumenter.Ecto do
  @behaviour Perfetto.Instrumenter

  @impl true
  def trace_specs do
    # Trace Ecto.Adapters.SQL.query!/4
    # Args: (adapter_meta, query_string, params, opts)
    # Extract: query_string ($2) and params ($3) as the trace message
    # No stacktrace capture — not useful for DB queries, saves overhead
    match_spec = [
      {[:"$1", :"$2", :"$3", :"$4"], [],
       [{:exception_trace}, {:message, {{:"$2", :"$3"}}}]}
    ]

    [{{Ecto.Adapters.SQL, :query!, 4}, match_spec}]
  end

  @impl true
  def on_call({Ecto.Adapters.SQL, :query!, _args}, {query, params}) do
    name = truncate(query, 120)
    annotations = %{query: query, params: inspect(params, limit: 10)}
    {name, annotations}
  end

  @impl true
  def on_return({Ecto.Adapters.SQL, :query!, 4}, {:ok, %{num_rows: n}}) do
    %{num_rows: n}
  end

  def on_return(_, _), do: nil

  defp truncate(s, max) when byte_size(s) > max, do: String.slice(s, 0, max) <> "..."
  defp truncate(s, _), do: s
end
```

## Example: Absinthe Instrumenter

```elixir
defmodule Perfetto.Instrumenter.Absinthe do
  @behaviour Perfetto.Instrumenter

  @impl true
  def trace_specs do
    # Trace Absinthe.Resolution.call/2
    # Extract the resolution struct ($1) for field path extraction
    match_spec = [
      {[:"$1", :_], [], [{:exception_trace}, {:message, :"$1"}]}
    ]

    [{{Absinthe.Resolution, :call, 2}, match_spec}]
  end

  @impl true
  def on_call({Absinthe.Resolution, :call, _args}, resolution) do
    field = resolution.definition.name
    parent = resolution.parent_type.name
    {"resolve #{parent}.#{field}", %{field: field, parent_type: parent}}
  end

  def on_call(_, _), do: :skip
end
```

## Writer Changes

All changes are in `lib/formatter/exunit_writer.ex` unless noted.

### New State Fields

```elixir
instrumenter_map: %{},       # %{{m, f, a} => instrumenter_module} — lookup for dispatch
instrumenter_modules: []     # [module] — for teardown
```

Built at init:

```elixir
instrumenter_specs =
  for mod <- instrumenter_modules do
    {mod, mod.trace_specs()}
  end

instrumenter_map =
  for {mod, specs} <- instrumenter_specs,
      {{m, f, a}, _match_spec} <- specs,
      into: %{} do
    {{m, f, a}, mod}
  end
```

### setup_tracing/1

Add instrumenter trace patterns after user trace calls. Each instrumenter provides its own match spec:

```elixir
# Existing: user trace calls with default match spec
for {m, f, a} <- trace_config do
  :erlang.trace_pattern(
    {m, f, a},
    [{:_, [], [{:exception_trace}, {:message, {:current_stacktrace, 20}}]}],
    []
  )
end

# New: instrumenter trace specs with custom match specs
for {mod, specs} <- instrumenter_specs,
    {{m, f, a}, match_spec} <- specs do
  :erlang.trace_pattern({m, f, a}, match_spec, [])
end
```

### teardown_tracing/1

Add instrumenter MFAs to the cleanup loop:

```elixir
for {mod, specs} <- instrumenter_specs,
    {{m, f, a}, _} <- specs do
  :erlang.trace_pattern({m, f, a}, false, [])
end
```

### process_single_event — :call dispatch

The existing dispatch at ~line 343 checks `span_type_for(mfa_key)` and falls through to `handle_user_trace_call` for `nil`. Extend the `nil` branch:

```elixir
nil ->
  case Map.get(state.instrumenter_map, mfa_key) do
    nil ->
      # Plain user trace call (existing path, unchanged)
      handle_user_trace_call(pid, group, mfa, message, ts, state)

    instrumenter_mod ->
      handle_instrumenter_call(pid, group, mfa, message, ts, instrumenter_mod, state)
  end
```

### handle_instrumenter_call (new)

Calls `on_call/2` and stores the result on the call stack alongside the existing fields:

```elixir
defp handle_instrumenter_call(pid, _group, mfa, message, ts, instrumenter_mod, state) do
  case instrumenter_mod.on_call({elem(mfa, 0), elem(mfa, 1), elem(mfa, 2)}, message) do
    {name, annotations} ->
      entry = %{
        mfa: {elem(mfa, 0), elem(mfa, 1), length(elem(mfa, 2))},
        start_ts: native_to_ns(ts),
        stacktrace: nil,
        name: name,
        annotations: annotations,
        instrumenter: instrumenter_mod
      }

      call_stacks = Map.update(state.call_stacks, pid, [entry], &[entry | &1])
      %{state | call_stacks: call_stacks}

    :skip ->
      state
  end
end
```

### handle_user_trace_return — on_return support

After popping the call stack entry (existing logic), check for an instrumenter and call `on_return/2` with the return value. The return value is already present in the `:return_from` trace message (`_result` at ~line 380) — stop ignoring it:

```elixir
defp process_single_event(
       pid,
       group,
       {:trace_ts, pid, :return_from, {m, f, arity}, result, ts},
       state
     ) do
  case span_type_for({m, f, arity}) do
    nil ->
      handle_user_trace_return(pid, group, {m, f, arity}, result, ts, state)
    # ... rest unchanged
  end
end
```

In `handle_user_trace_return`, after building the completed trace:

```elixir
return_annotations =
  case entry do
    %{instrumenter: mod} when not is_nil(mod) ->
      if function_exported?(mod, :on_return, 2),
        do: mod.on_return(entry.mfa, result),
        else: nil

    _ ->
      nil
  end

completed = %{
  mfa: entry.mfa,
  start_ts: entry.start_ts,
  end_ts: end_ts,
  pid: pid,
  stacktrace: entry[:stacktrace],
  name: entry[:name],
  call_annotations: entry[:annotations],
  return_annotations: return_annotations
}
```

Note: `handle_user_trace_return` gains a `result` parameter. For the `:exception_from` case, pass the `{class, value}` tuple or `nil`.

### Rendering — build_direct_trace_packets and build_spawned_packets

Where traces are rendered to slices (~line 827 and ~line 960), use instrumenter-provided name/annotations when present:

```elixir
# Instead of always:
name = format_mfa(trace.mfa)
frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)

# Do:
name = trace[:name] || format_mfa(trace.mfa)

begin_opts = [name: name, sequence_id: track_uuid]

begin_opts =
  if trace.stacktrace do
    frames = Perfetto.Stacktrace.from_otp(trace.stacktrace)
    Keyword.put(begin_opts, :callstack, frames)
  else
    begin_opts
  end

begin_opts =
  if trace[:call_annotations] do
    Keyword.put(begin_opts, :debug, trace.call_annotations)
  else
    begin_opts
  end

end_opts = [sequence_id: track_uuid]

end_opts =
  if trace[:return_annotations] do
    Keyword.put(end_opts, :debug, trace.return_annotations)
  else
    end_opts
  end
```

This applies in three places:
1. `build_direct_trace_packets/3` (~line 815)
2. The spawned trace rendering loop in `build_spawned_packets/7` (~line 953)
3. `build_unmatched_packets/2` (~line 984)

### ExUnit Formatter (lib/formatter/exunit.ex)

Read instrumenters from config and pass to Writer init:

```elixir
instrumenters = config[:instrumenters] || parse_instrumenters_env()
```

Where `parse_instrumenters_env/0` reads `PERFETTO_INSTRUMENTERS` and maps short names to modules:

```elixir
defp parse_instrumenters_env do
  case System.get_env("PERFETTO_INSTRUMENTERS") do
    nil -> []
    str ->
      str
      |> String.split(",", trim: true)
      |> Enum.map(fn
        "ecto" -> Perfetto.Instrumenter.Ecto
        "absinthe" -> Perfetto.Instrumenter.Absinthe
        other -> Module.concat([Perfetto, Instrumenter, Macro.camelize(other)])
      end)
  end
end
```

## Data Flow Summary

```
:erlang.trace_pattern({M,F,A}, instrumenter_match_spec, [])
                    |
                    v
{:trace_ts, pid, :call, {M,F,Args}, message, ts}    <-- message shaped by match spec
                    |
                    v
          maybe_register_seed (unchanged)
                    |
                    v
          ProcessTracker.handle_trace (unchanged)
                    |
                    v
          process_single_event :call
                    |
          span_type_for -> nil
                    |
          instrumenter_map lookup -> Perfetto.Instrumenter.Ecto
                    |
                    v
          handle_instrumenter_call
            -> Ecto.on_call({M,F,Args}, message)
            -> {name, annotations}
            -> push to call_stacks (same structure, + name/annotations/instrumenter)
                    |
                    ... time passes ...
                    |
{:trace_ts, pid, :return_from, {M,F,A}, result, ts}
                    |
                    v
          handle_user_trace_return
            -> pop from call_stacks
            -> Ecto.on_return({M,F,A}, result) -> return_annotations
            -> store in completed_traces[module]
                    |
                    ... module finishes ...
                    |
                    v
          do_flush_module
            -> build_direct_trace_packets / build_spawned_packets
            -> uses trace.name instead of format_mfa(trace.mfa)
            -> uses trace.call_annotations as begin_slice debug annotations
            -> uses trace.return_annotations as end_slice debug annotations
            -> Perfetto.encode -> write to file
```

## File Change Summary

| File | Change | Estimated Size |
|------|--------|----------------|
| `lib/perfetto/instrumenter.ex` | New — behaviour definition | ~30 lines |
| `lib/perfetto/instrumenter/ecto.ex` | New — Ecto instrumenter | ~40 lines |
| `lib/perfetto/instrumenter/absinthe.ex` | New — Absinthe instrumenter | ~30 lines |
| `lib/formatter/exunit.ex` | Read instrumenter config, pass to Writer | ~15 lines |
| `lib/formatter/exunit_writer.ex` | Init, dispatch, call/return handling, rendering | ~80 lines changed |
