defmodule Perfetto.Tracer.CompilationTracer do
  @moduledoc """
  A compilation tracer that dumps events to a JSONL file.

  Captures Elixir compiler events and writes them asynchronously
  to a JSONL file to avoid slowing down compilation.

  ## Usage

  Add to your `mix.exs` to enable during compilation:

      def project do
        [
          # ...
          elixirc_options: [tracers: [Perfetto.Tracer.CompilationTracer]]
        ]
      end

  ## Configuration

  Environment variables (highest priority):

    * `PERFETTO_COMPILE_TRACE_OUTPUT` - output file path for the JSONL trace

  Application config (fallback):

      config :perfetto, Perfetto.Tracer.CompilationTracer,
        output_path: "compilation_trace.jsonl"

  Default: `compilation_trace.jsonl` in the current directory.

  ## Output Format

  Each line is a JSON object:

      {"timestamp":"2024-01-15T10:30:45.123456Z","event":"remote_function","file":"lib/foo.ex","line":42,"data":{...}}
  """

  @doc """
  Trace callback invoked by the Elixir compiler.

  Dispatches events asynchronously to the writer process to avoid
  blocking compilation.
  """
  @spec trace(term(), Macro.Env.t()) :: :ok
  def trace(event, env) do
    Perfetto.Tracer.CompilationTracer.Writer.write_event(event, env)
    :ok
  end
end

defmodule Perfetto.Tracer.CompilationTracer.Writer do
  @moduledoc false

  use GenServer

  @default_output_path "compilation_trace.jsonl"

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  Asynchronously writes an event to the trace file.
  Starts the writer process if not already running.
  """
  @spec write_event(term(), Macro.Env.t()) :: :ok
  def write_event(event, env) do
    ensure_started()
    GenServer.cast(__MODULE__, {:write, event, env})
  end

  defp ensure_started do
    case Process.whereis(__MODULE__) do
      nil ->
        case start_link() do
          {:ok, _pid} -> :ok
          {:error, {:already_started, _pid}} -> :ok
          _other -> :ok
        end

      _pid ->
        :ok
    end
  end

  @impl true
  def init(_opts) do
    output_path = get_output_path()
    {:ok, file} = File.open(output_path, [:append, :utf8])
    {:ok, %{file: file, output_path: output_path}}
  end

  @impl true
  def handle_cast({:write, event, env}, state) do
    entry = build_entry(event, env)
    line = :json.encode(entry) <> "\n"
    IO.write(state.file, line)
    {:noreply, state}
  end

  @impl true
  def terminate(_reason, state) do
    File.close(state.file)
    :ok
  end

  defp get_output_path do
    cond do
      path = System.get_env("PERFETTO_COMPILE_TRACE_OUTPUT") -> path
      true -> app_config_path()
    end
  end

  defp app_config_path do
    Application.get_env(:perfetto, Perfetto.Tracer.CompilationTracer, [])
    |> Keyword.get(:output_path, @default_output_path)
  end

  defp build_entry(event, env) do
    %{
      timestamp: timestamp(),
      event: event_name(event),
      file: env.file,
      line: env.line,
      module: inspect(env.module),
      data: event_data(event)
    }
  end

  defp timestamp do
    DateTime.utc_now()
    |> DateTime.to_iso8601()
  end

  defp event_name(:start), do: "start"
  defp event_name(:stop), do: "stop"
  defp event_name(:defmodule), do: "defmodule"
  defp event_name({name, _meta, _module, _opts}) when name in [:import, :alias, :require], do: Atom.to_string(name)
  defp event_name({name, _meta, _alias, _as, _opts}) when name in [:alias], do: Atom.to_string(name)
  defp event_name({name, _meta, _module, _name, _arity}) when is_atom(name), do: Atom.to_string(name)
  defp event_name({name, _meta, _module, _keys}) when name == :struct_expansion, do: "struct_expansion"
  defp event_name({name, _app, _path, _return}) when name == :compile_env, do: "compile_env"
  defp event_name({:on_module, _bytecode, _ignore}), do: "on_module"
  defp event_name({name, _meta, _module, _name, _arities}) when name == :imported_quoted, do: "imported_quoted"
  defp event_name({name, _meta, _as, _alias}) when name == :alias_expansion, do: "alias_expansion"
  defp event_name({name, _meta, _module}) when name == :alias_reference, do: "alias_reference"
  defp event_name(event) when is_tuple(event), do: event |> elem(0) |> Atom.to_string()
  defp event_name(event) when is_atom(event), do: Atom.to_string(event)
  defp event_name(_event), do: "unknown"

  defp event_data(:start), do: %{}
  defp event_data(:stop), do: %{}
  defp event_data(:defmodule), do: %{}

  defp event_data({:import, meta, module, opts}) do
    %{module: inspect(module), meta: sanitize_meta(meta), opts: inspect(opts)}
  end

  defp event_data({:alias, meta, alias, as, opts}) do
    %{alias: inspect(alias), as: inspect(as), meta: sanitize_meta(meta), opts: inspect(opts)}
  end

  defp event_data({:alias_expansion, meta, as, alias}) do
    %{as: inspect(as), alias: inspect(alias), meta: sanitize_meta(meta)}
  end

  defp event_data({:alias_reference, meta, module}) do
    %{module: inspect(module), meta: sanitize_meta(meta)}
  end

  defp event_data({:require, meta, module, opts}) do
    %{module: inspect(module), meta: sanitize_meta(meta), opts: inspect(opts)}
  end

  defp event_data({:struct_expansion, meta, module, keys}) do
    %{module: inspect(module), meta: sanitize_meta(meta), keys: keys}
  end

  defp event_data({type, meta, module, name, arity})
       when type in [
              :remote_function,
              :remote_macro,
              :local_function,
              :local_macro,
              :imported_function,
              :imported_macro
            ] do
    %{
      module: inspect(module),
      name: Atom.to_string(name),
      arity: arity,
      meta: sanitize_meta(meta)
    }
  end

  defp event_data({:imported_quoted, meta, module, name, arities}) do
    %{
      module: inspect(module),
      name: Atom.to_string(name),
      arities: arities,
      meta: sanitize_meta(meta)
    }
  end

  defp event_data({:compile_env, app, path, return}) do
    %{
      app: Atom.to_string(app),
      path: Enum.map(path, &inspect/1),
      return: inspect(return)
    }
  end

  defp event_data({:on_module, _bytecode, _ignore}) do
    %{}
  end

  defp event_data(_event), do: %{}

  defp sanitize_meta(meta) when is_list(meta) do
    meta
    |> Keyword.take([:line, :column, :from_macro])
    |> Map.new()
  end

  defp sanitize_meta(_), do: %{}
end
