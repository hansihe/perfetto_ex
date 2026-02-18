defmodule Mix.Tasks.Perfetto.Process.CompileTrace do
  @moduledoc """
  Convert Elixir compilation trace JSONL to Perfetto trace format.

  ## Usage

      mix perfetto.convert input.jsonl output.pftrace

  The output can be loaded directly into https://ui.perfetto.dev/
  """
  use Mix.Task

  @shortdoc "Convert Elixir compilation trace JSONL to Perfetto trace format"

  @parent_track_uuid 1000
  @file_track_uuid_start 2000

  @impl Mix.Task
  def run(args) do
    case args do
      [input_path, output_path] ->
        unless File.exists?(input_path) do
          Mix.raise("Input file not found: #{input_path}")
        end

        convert(input_path, output_path)

      _ ->
        Mix.raise("Usage: mix perfetto.convert <input.jsonl> <output.pftrace>")
    end
  end

  defp convert(input_path, output_path) do
    Mix.shell().info("Reading #{input_path}...")
    state = parse_events(input_path)

    Mix.shell().info("  Files with start events: #{map_size(state.start_events)}")
    Mix.shell().info("  Files with stop events: #{map_size(state.stop_events)}")
    Mix.shell().info("  Modules mapped: #{map_size(state.module_to_file)}")
    Mix.shell().info("  Files with dependencies: #{map_size(state.file_dependencies)}")
    Mix.shell().info("  Files with module events: #{map_size(state.module_events)}")
    Mix.shell().info("  Instant events: #{length(state.instant_events)}")

    if is_nil(state.min_ts) do
      Mix.raise("No events found!")
    end

    module_spans = build_module_spans(state.module_events)

    total_module_spans =
      module_spans |> Map.values() |> Enum.map(&length/1) |> Enum.sum()

    Mix.shell().info("  Module spans: #{total_module_spans}")

    {spans, file_to_idx} = build_file_spans(state.start_events, state.stop_events)
    Mix.shell().info("  Valid spans: #{length(spans)}")

    flows = build_flows(file_to_idx, state.file_dependencies, state.module_to_file)
    Mix.shell().info("  Dependency flows: #{length(flows)}")

    Mix.shell().info("Writing #{output_path}...")

    packets =
      generate_packets(spans, file_to_idx, module_spans, state.instant_events, flows, state.min_ts)

    {:ok, iodata} = Perfetto.encode(packets)
    File.write!(output_path, iodata)

    Mix.shell().info("Done!")
  end

  # --- Parsing ---

  defp parse_events(path) do
    initial_state = %{
      start_events: %{},
      stop_events: %{},
      module_to_file: %{},
      file_dependencies: %{},
      module_events: %{},
      instant_events: [],
      min_ts: nil
    }

    path
    |> File.stream!()
    |> Enum.reduce(initial_state, &process_line/2)
    |> Map.update!(:instant_events, &Enum.reverse/1)
  end

  defp process_line(line, state) do
    case safe_json_decode(line) do
      {:ok, entry} -> process_event(entry, state)
      :error -> state
    end
  end

  defp safe_json_decode(line) do
    {:ok, :json.decode(line)}
  rescue
    _ -> :error
  end

  # start: record first start time per file
  defp process_event(%{"event" => "start", "file" => file, "timestamp" => ts_str}, state)
       when file != "" do
    ts = parse_timestamp_ns(ts_str)

    state
    |> update_min_ts(ts)
    |> put_start_event(file, ts)
  end

  # stop: record last stop time per file
  defp process_event(%{"event" => "stop", "file" => file, "timestamp" => ts_str}, state)
       when file != "" do
    ts = parse_timestamp_ns(ts_str)

    state
    |> update_min_ts(ts)
    |> Map.update!(:stop_events, &Map.put(&1, file, ts))
  end

  # on_module: map module -> file, record module end event
  defp process_event(%{"event" => "on_module", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    module = Map.get(entry, "module", "")
    file = Map.get(entry, "file", "")

    state = update_min_ts(state, ts)

    state =
      if module != "" and file != "" do
        Map.update!(state, :module_to_file, &Map.put(&1, module, file))
      else
        state
      end

    if file != "" do
      add_module_event(state, file, {ts, :end, module})
    else
      state
    end
  end

  # defmodule: record module start event
  defp process_event(%{"event" => "defmodule", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    module = Map.get(entry, "module", "")

    state = update_min_ts(state, ts)

    if file != "" do
      add_module_event(state, file, {ts, :start, module})
    else
      state
    end
  end

  # Dependency-tracking events that also record instants
  defp process_event(%{"event" => event_type, "timestamp" => ts_str} = entry, state)
       when event_type in ~w(struct_expansion require import) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    dep_module = get_in(entry, ["data", "module"]) || ""

    state =
      if dep_module != "" and file != "" do
        add_dependency(state, file, dep_module)
      else
        state
      end

    label = if dep_module != "", do: strip_elixir_prefix(dep_module), else: "?"

    event_name =
      case event_type do
        "struct_expansion" -> "struct"
        other -> other
      end

    add_instant(state, file, ts, event_name, label)
  end

  defp process_event(%{"event" => "remote_macro", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    data = Map.get(entry, "data", %{})
    dep_module = Map.get(data, "module", "")
    name = Map.get(data, "name", "?")

    state =
      if dep_module != "" and file != "" do
        add_dependency(state, file, dep_module)
      else
        state
      end

    module_short = strip_elixir_prefix(dep_module)
    add_instant(state, file, ts, "remote_macro", "#{module_short}.#{name}")
  end

  defp process_event(%{"event" => "remote_function", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    data = Map.get(entry, "data", %{})
    name = Map.get(data, "name", "?")
    module = strip_elixir_prefix(Map.get(data, "module", ""))
    add_instant(state, file, ts, "remote_fn", "#{module}.#{name}")
  end

  defp process_event(%{"event" => "local_macro", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    name = get_in(entry, ["data", "name"]) || "?"
    add_instant(state, file, ts, "local_macro", name)
  end

  defp process_event(%{"event" => "imported_macro", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    data = Map.get(entry, "data", %{})
    name = Map.get(data, "name", "?")
    module = strip_elixir_prefix(Map.get(data, "module", ""))
    add_instant(state, file, ts, "imported_macro", "#{module}.#{name}")
  end

  defp process_event(%{"event" => "alias", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    module = strip_elixir_prefix(get_in(entry, ["data", "module"]) || "")
    add_instant(state, file, ts, "alias", module)
  end

  defp process_event(%{"event" => "compile_env", "timestamp" => ts_str} = entry, state) do
    ts = parse_timestamp_ns(ts_str)
    file = Map.get(entry, "file", "")
    app = get_in(entry, ["data", "app"]) || "?"
    add_instant(state, file, ts, "compile_env", app)
  end

  defp process_event(_entry, state), do: state

  # --- Building ---

  defp build_module_spans(module_events) do
    for {filepath, events} <- module_events,
        sorted = Enum.sort_by(events, &elem(&1, 0)),
        spans = validate_module_stack(sorted, filepath, [], []),
        spans != [],
        into: %{} do
      {filepath, spans}
    end
  end

  defp validate_module_stack([], filepath, stack, spans) do
    for {_ts, module} <- stack do
      Mix.shell().info("  WARNING: Unclosed defmodule: #{module} in #{filepath}")
    end

    Enum.reverse(spans)
  end

  defp validate_module_stack([{ts, :start, module} | rest], filepath, stack, spans) do
    validate_module_stack(rest, filepath, [{ts, module} | stack], spans)
  end

  defp validate_module_stack([{_ts, :end, module} | rest], filepath, [], spans) do
    Mix.shell().info("  WARNING: on_module without defmodule: #{module} in #{filepath}")
    validate_module_stack(rest, filepath, [], spans)
  end

  defp validate_module_stack(
         [{end_ts, :end, module} | rest],
         filepath,
         [{start_ts, start_module} | stack],
         spans
       ) do
    if start_module != module do
      Mix.shell().info(
        "  WARNING: Mismatched module nesting in #{filepath}: " <>
          "defmodule #{start_module} closed by on_module #{module}"
      )
    end

    validate_module_stack(rest, filepath, stack, [{start_ts, end_ts, module} | spans])
  end

  defp build_file_spans(start_events, stop_events) do
    spans =
      for {filepath, start_ts} <- start_events,
          stop_ts = Map.get(stop_events, filepath),
          stop_ts != nil,
          stop_ts > start_ts do
        {filepath, start_ts, stop_ts}
      end
      |> Enum.sort_by(&elem(&1, 1))

    file_to_idx =
      spans
      |> Enum.with_index()
      |> Map.new(fn {{filepath, _, _}, idx} -> {filepath, idx} end)

    {spans, file_to_idx}
  end

  defp build_flows(file_to_idx, file_dependencies, module_to_file) do
    for {filepath, dep_modules} <- file_dependencies,
        to_idx = Map.get(file_to_idx, filepath),
        to_idx != nil,
        dep_module <- dep_modules,
        dep_file = Map.get(module_to_file, dep_module),
        dep_file != nil,
        dep_file != filepath,
        from_idx = Map.get(file_to_idx, dep_file),
        from_idx != nil,
        uniq: true do
      {from_idx, to_idx}
    end
  end

  # --- Packet Generation ---

  defp generate_packets(spans, file_to_idx, module_spans, instant_events, flows, min_ts) do
    flow_maps = build_flow_maps(flows)

    file_packets =
      spans
      |> Enum.with_index()
      |> Enum.flat_map(fn {{filepath, start_ts, stop_ts}, idx} ->
        track_uuid = @file_track_uuid_start + idx
        display_name = extract_filename(filepath)
        rel_start = start_ts - min_ts
        rel_stop = stop_ts - min_ts

        end_opts =
          []
          |> maybe_put(:flow_ids, Map.get(flow_maps.outgoing, idx))
          |> maybe_put(:terminating_flow_ids, Map.get(flow_maps.incoming, idx))

        [
          Perfetto.describe_slice_track(track_uuid, "compile", parent_uuid: @parent_track_uuid),
          Perfetto.begin_slice(track_uuid, rel_start, name: display_name),
          Perfetto.end_slice(track_uuid, rel_stop, end_opts)
        ]
      end)

    module_packets =
      Enum.flat_map(module_spans, fn {filepath, spans_list} ->
        case Map.get(file_to_idx, filepath) do
          nil ->
            []

          span_idx ->
            track_uuid = @file_track_uuid_start + span_idx

            Enum.flat_map(spans_list, fn {start_ts, end_ts, module_name} ->
              display = strip_elixir_prefix(module_name)
              rel_start = start_ts - min_ts
              rel_end = end_ts - min_ts

              [
                Perfetto.begin_slice(track_uuid, rel_start, name: display),
                Perfetto.end_slice(track_uuid, rel_end)
              ]
            end)
        end
      end)

    instant_packets =
      for {filepath, ts, event_name, label} <- instant_events,
          span_idx = Map.get(file_to_idx, filepath),
          span_idx != nil do
        track_uuid = @file_track_uuid_start + span_idx
        rel_ts = ts - min_ts
        Perfetto.instant(track_uuid, rel_ts, name: "#{event_name}: #{label}")
      end

    [Perfetto.describe_slice_track(@parent_track_uuid, "File Compilation")] ++
      file_packets ++ module_packets ++ instant_packets
  end

  defp build_flow_maps(flows) do
    {outgoing, incoming} =
      flows
      |> Enum.with_index(1)
      |> Enum.reduce({%{}, %{}}, fn {{from_idx, to_idx}, flow_id}, {out, inc} ->
        out = Map.update(out, from_idx, [flow_id], &[flow_id | &1])
        inc = Map.update(inc, to_idx, [flow_id], &[flow_id | &1])
        {out, inc}
      end)

    %{outgoing: outgoing, incoming: incoming}
  end

  # --- Helpers ---

  defp parse_timestamp_ns(ts_str) do
    {:ok, dt, _offset} = DateTime.from_iso8601(ts_str)
    DateTime.to_unix(dt, :nanosecond)
  end

  defp extract_filename(filepath) do
    parts = Path.split(filepath)

    case Enum.find_index(parts, &(&1 == "lib")) do
      nil -> Path.basename(filepath)
      idx -> parts |> Enum.drop(idx) |> Path.join()
    end
  end

  defp strip_elixir_prefix("Elixir." <> rest), do: rest
  defp strip_elixir_prefix(other), do: other

  defp update_min_ts(%{min_ts: nil} = state, ts), do: %{state | min_ts: ts}
  defp update_min_ts(%{min_ts: current} = state, ts) when ts < current, do: %{state | min_ts: ts}
  defp update_min_ts(state, _ts), do: state

  defp put_start_event(state, file, ts) do
    if Map.has_key?(state.start_events, file) do
      state
    else
      Map.update!(state, :start_events, &Map.put(&1, file, ts))
    end
  end

  defp add_module_event(state, file, event) do
    Map.update!(state, :module_events, &Map.update(&1, file, [event], fn evts -> [event | evts] end))
  end

  defp add_dependency(state, file, dep_module) do
    Map.update!(state, :file_dependencies, fn deps ->
      Map.update(deps, file, MapSet.new([dep_module]), &MapSet.put(&1, dep_module))
    end)
  end

  defp add_instant(state, "", _ts, _event_name, _label), do: state

  defp add_instant(state, file, ts, event_name, label) do
    Map.update!(state, :instant_events, &[{file, ts, event_name, label} | &1])
  end

  defp maybe_put(opts, _key, nil), do: opts
  defp maybe_put(opts, key, value), do: Keyword.put(opts, key, value)
end
