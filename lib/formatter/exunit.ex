defmodule Perfetto.ExUnitFormatter do
  @moduledoc """
  An ExUnit formatter that emits a Perfetto trace of the test run.

  ## Usage

      mix test --formatter Perfetto.ExUnitFormatter

  Or add to your ExUnit configuration in `test/test_helper.exs`:

      ExUnit.start(formatters: [ExUnit.CLIFormatter, Perfetto.ExUnitFormatter])

  The output can be loaded directly into https://ui.perfetto.dev/

  ## Configuration

  Environment variables (highest priority):

    * `PERFETTO_OUTPUT` - full output file path, skips auto-generated name
    * `PERFETTO_OUTPUT_PREFIX` - prefix for the auto-generated file name

  Application config (fallback):

      config :perfetto, Perfetto.ExUnitFormatter,
        output_prefix: "exunit_trace_"
  """

  use GenServer

  @default_output_prefix "exunit_trace_"
  @suite_track_uuid 1000
  @module_track_uuid_start 2000

  @impl true
  def init(_opts) do
    {:ok,
     %{
       start_ts: nil,
       modules: %{},
       tests: %{},
       next_uuid: @module_track_uuid_start,
       pending_tests: %{}
     }}
  end

  @impl true
  def handle_cast({:suite_started, _opts}, state) do
    {:noreply,
     %{
       state
       | start_ts: now(),
         modules: %{},
         tests: %{},
         next_uuid: @module_track_uuid_start,
         pending_tests: %{}
     }}
  end

  def handle_cast({:module_started, test_module}, state) do
    uuid = state.next_uuid

    modules =
      Map.put(state.modules, test_module.name, %{start_ts: now(), end_ts: nil, uuid: uuid})

    {:noreply, %{state | modules: modules, next_uuid: uuid + 1}}
  end

  def handle_cast({:module_finished, test_module}, state) do
    modules =
      case Map.get(state.modules, test_module.name) do
        nil -> state.modules
        info -> Map.put(state.modules, test_module.name, %{info | end_ts: now()})
      end

    {:noreply, %{state | modules: modules}}
  end

  def handle_cast({:test_started, test}, state) do
    pending = Map.put(state.pending_tests, {test.module, test.name}, now())
    {:noreply, %{state | pending_tests: pending}}
  end

  def handle_cast({:test_finished, test}, state) do
    key = {test.module, test.name}
    {start_ts, pending} = Map.pop(state.pending_tests, key)

    if start_ts do
      test_data = %{start_ts: start_ts, end_ts: now(), state: test.state}
      tests = Map.put(state.tests, key, test_data)
      {:noreply, %{state | tests: tests, pending_tests: pending}}
    else
      {:noreply, %{state | pending_tests: pending}}
    end
  end

  def handle_cast({:suite_finished, _times_us}, state) do
    packets = generate_packets(state)
    {:ok, iodata} = Perfetto.encode(packets)
    output_path = output_path()
    File.write!(output_path, iodata)
    IO.puts("\nPerfetto trace written to #{output_path}")
    {:noreply, state}
  end

  def handle_cast(_msg, state) do
    {:noreply, state}
  end

  # --- Packet Generation ---

  defp generate_packets(state) do
    min_ts = state.start_ts

    module_packets =
      state.modules
      |> Enum.sort_by(fn {_name, info} -> info.start_ts end)
      |> Enum.flat_map(fn {module_name, info} ->
        display = inspect(module_name)

        if info.end_ts do
          [
            Perfetto.describe_slice_track(info.uuid, "test", parent_uuid: @suite_track_uuid),
            Perfetto.begin_slice(info.uuid, info.start_ts - min_ts, name: display),
            Perfetto.end_slice(info.uuid, info.end_ts - min_ts)
          ]
        else
          [
            Perfetto.describe_slice_track(info.uuid, "test", parent_uuid: @suite_track_uuid),
            Perfetto.begin_slice(info.uuid, info.start_ts - min_ts, name: display)
          ]
        end
      end)

    test_packets =
      state.tests
      |> Enum.sort_by(fn {_key, data} -> data.start_ts end)
      |> Enum.flat_map(fn {{module_name, test_name}, data} ->
        case Map.get(state.modules, module_name) do
          nil ->
            []

          module_info ->
            name = format_test_name(test_name, data.state)

            [
              Perfetto.begin_slice(module_info.uuid, data.start_ts - min_ts, name: name),
              Perfetto.end_slice(module_info.uuid, data.end_ts - min_ts)
            ]
        end
      end)

    suite_name = "ExUnit: " <> project_name()
    [Perfetto.describe_slice_track(@suite_track_uuid, suite_name) | module_packets ++ test_packets]
  end

  defp output_path do
    cond do
      path = System.get_env("PERFETTO_OUTPUT") -> path
      prefix = System.get_env("PERFETTO_OUTPUT_PREFIX") -> auto_path(prefix)
      true -> auto_path(app_config_prefix())
    end
  end

  defp auto_path(prefix) do
    prefix <> project_name() <> "_" <> timestamp_suffix() <> ".pftrace"
  end

  defp app_config_prefix do
    Application.get_env(:perfetto, __MODULE__, [])
    |> Keyword.get(:output_prefix, @default_output_prefix)
  end

  defp now, do: System.monotonic_time(:nanosecond)

  defp project_name do
    case Mix.Project.get() do
      nil -> "unknown"
      mod -> mod.project()[:app] |> Atom.to_string()
    end
  end

  defp timestamp_suffix do
    {{y, mo, d}, {h, mi, s}} = :calendar.local_time()
    :io_lib.format("~4..0B~2..0B~2..0B_~2..0B~2..0B~2..0B", [y, mo, d, h, mi, s])
    |> IO.iodata_to_binary()
  end

  defp format_test_name(test_name, state) do
    name = test_name |> Atom.to_string() |> String.replace_prefix("test ", "")

    case state do
      nil -> name
      {:failed, _} -> "FAIL: #{name}"
      {:excluded, _} -> "SKIP: #{name}"
      {:skipped, _} -> "SKIP: #{name}"
      {:invalid, _} -> "INVALID: #{name}"
      _ -> name
    end
  end
end
