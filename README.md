# Perfetto

Elixir tools for generating [Perfetto](https://perfetto.dev/) traces. Visualize your test runs and compilation as flame charts by uploading traces to [ui.perfetto.dev](https://ui.perfetto.dev/).

## Installation

Add `perfetto` to your list of dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:perfetto, "~> 0.1.0"}
  ]
end
```

## ExUnit Formatter

Generate a Perfetto trace of your test suite. Each test module gets its own track, with individual tests shown as slices within it.

```sh
mix test --formatter Perfetto.ExUnitFormatter
```

This writes a `.pftrace` file to the current directory (e.g. `exunit_trace_myapp_20260218_143022.pftrace`). Upload it to [ui.perfetto.dev](https://ui.perfetto.dev/) to view the trace.

You can combine it with the default formatter to keep normal output:

```sh
mix test --formatter Perfetto.ExUnitFormatter --formatter ExUnit.CLIFormatter
```

### Configuration

Control where the trace file is written via environment variables:

```sh
# Set the full output path
PERFETTO_OUTPUT=trace.pftrace mix test --formatter Perfetto.ExUnitFormatter

# Or set a prefix (the app name and timestamp are appended automatically)
PERFETTO_OUTPUT_PREFIX=my_traces/ mix test --formatter Perfetto.ExUnitFormatter
```

Application config works as a fallback:

```elixir
config :perfetto, Perfetto.ExUnitFormatter,
  output_prefix: "exunit_trace_"   # default
```

## Compilation Tracer

Trace Elixir compilation events and convert them to Perfetto format to understand what the compiler is doing and where time is spent.

### 1. Enable the tracer

In your `mix.exs`:

```elixir
def project do
  [
    # ...
    elixirc_options: [tracers: [Perfetto.Tracer.CompilationTracer]]
  ]
end
```

This writes compiler events to `compilation_trace.jsonl` in the current directory.

### 2. Convert to Perfetto format

```sh
mix perfetto.process.compile_trace compilation_trace.jsonl compilation.pftrace
```

Then upload `compilation.pftrace` to [ui.perfetto.dev](https://ui.perfetto.dev/).

The trace shows per-file compilation spans with module definitions nested inside, plus dependency flow arrows between files.

### Configuration

```sh
# Control where the JSONL trace is written
PERFETTO_COMPILE_TRACE_OUTPUT=traces/compile.jsonl mix compile
```

Application config works as a fallback:

```elixir
config :perfetto, Perfetto.Tracer.CompilationTracer,
  output_path: "compilation_trace.jsonl"   # default
```

## Programmatic API

Build custom Perfetto traces using the `Perfetto` module directly:

```elixir
packets = [
  Perfetto.describe_slice_track(1, "my_track"),
  Perfetto.begin_slice(1, 1000, name: "work"),
  Perfetto.end_slice(1, 2000)
]

{:ok, iodata} = Perfetto.encode(packets)
File.write!("trace.pftrace", iodata)
```

See the `Perfetto` module docs for the full API including counter tracks, instant events, and flow IDs.
