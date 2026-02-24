defmodule Perfetto.Interner do
  @moduledoc """
  Tracks interned callstack data for efficient Perfetto traces.

  When the same callstack appears on many events, interning avoids repeating
  the full frame data each time. Instead, each unique string, frame, and
  callstack gets an integer ID (IID), and events reference the IID.

  This is a pure data structure — no process required. Thread it through
  calls to `intern_callstack/2`, then emit the interned data with `to_packet/1`.

  ## Example

      interner = Perfetto.Interner.new()

      frames = Perfetto.Stacktrace.from_otp(stacktrace)
      {cs_iid, interner} = Perfetto.Interner.intern_callstack(interner, frames)

      packets = [
        Perfetto.Interner.to_packet(interner),
        Perfetto.describe_slice_track(1, "track"),
        Perfetto.begin_slice(1, 1000, name: "work", callstack_iid: cs_iid),
        Perfetto.end_slice(1, 2000)
      ]

      {:ok, iodata} = Perfetto.encode(packets)
  """

  defstruct function_names: %{},
            source_paths: %{},
            frames: %{},
            callstacks: %{},
            next_fn_iid: 1,
            next_sp_iid: 1,
            next_frame_iid: 1,
            next_cs_iid: 1

  @doc """
  Creates a new empty interner.
  """
  def new, do: %__MODULE__{}

  @doc """
  Interns a callstack (list of frame maps) and returns `{callstack_iid, interner}`.

  Frame maps use the same format as `Perfetto.Stacktrace.from_otp/1` output:

    * `:function_name` (required) — e.g. `"MyApp.Worker.do_work/2"`
    * `:source_file` (optional) — e.g. `"lib/worker.ex"`
    * `:line_number` (optional) — e.g. `42`

  If the same callstack (identical frames in the same order) has already been
  interned, the existing IID is returned without allocating new IIDs.
  """
  def intern_callstack(%__MODULE__{} = interner, frames) when is_list(frames) do
    {frame_iids, interner} =
      Enum.map_reduce(frames, interner, fn frame, acc ->
        intern_frame(acc, frame)
      end)

    cs_key = frame_iids

    case interner.callstacks do
      %{^cs_key => iid} ->
        {iid, interner}

      _ ->
        iid = interner.next_cs_iid

        interner = %{
          interner
          | callstacks: Map.put(interner.callstacks, cs_key, iid),
            next_cs_iid: iid + 1
        }

        {iid, interner}
    end
  end

  @doc """
  Emits a `TracePacket` containing all interned data.

  Place this packet before any events that reference the interned IIDs.
  Interned data is scoped to a sequence — pass the same `sequence_id` used
  for the events that reference these IIDs.
  """
  def to_packet(%__MODULE__{} = interner, sequence_id \\ 1) do
    interned_data = %{
      function_names: to_interned_strings(interner.function_names),
      source_paths: to_interned_strings(interner.source_paths),
      frames: to_interned_frames(interner.frames),
      callstacks: to_interned_callstacks(interner.callstacks)
    }

    %{
      interned_data: interned_data,
      optional_trusted_packet_sequence_id: {:trusted_packet_sequence_id, sequence_id}
    }
  end

  defp intern_frame(%__MODULE__{} = interner, frame) do
    {fn_iid, interner} = intern_function_name(interner, frame.function_name)

    {sp_iid, interner} =
      case Map.get(frame, :source_file) do
        nil -> {nil, interner}
        path -> intern_source_path(interner, path)
      end

    line = Map.get(frame, :line_number)
    frame_key = {fn_iid, sp_iid, line}

    case interner.frames do
      %{^frame_key => iid} ->
        {iid, interner}

      _ ->
        iid = interner.next_frame_iid

        interner = %{
          interner
          | frames: Map.put(interner.frames, frame_key, iid),
            next_frame_iid: iid + 1
        }

        {iid, interner}
    end
  end

  defp intern_function_name(%__MODULE__{} = interner, name) do
    case interner.function_names do
      %{^name => iid} ->
        {iid, interner}

      _ ->
        iid = interner.next_fn_iid

        interner = %{
          interner
          | function_names: Map.put(interner.function_names, name, iid),
            next_fn_iid: iid + 1
        }

        {iid, interner}
    end
  end

  defp intern_source_path(%__MODULE__{} = interner, path) do
    case interner.source_paths do
      %{^path => iid} ->
        {iid, interner}

      _ ->
        iid = interner.next_sp_iid

        interner = %{
          interner
          | source_paths: Map.put(interner.source_paths, path, iid),
            next_sp_iid: iid + 1
        }

        {iid, interner}
    end
  end

  defp to_interned_strings(map) do
    Enum.map(map, fn {str, iid} -> %{iid: iid, str: str} end)
  end

  defp to_interned_frames(map) do
    Enum.map(map, fn {{fn_iid, sp_iid, line}, iid} ->
      frame = %{iid: iid, function_name_id: fn_iid}

      frame =
        case sp_iid do
          nil -> frame
          _ -> Map.put(frame, :source_path_iid, sp_iid)
        end

      case line do
        nil -> frame
        _ -> Map.put(frame, :line_number, line)
      end
    end)
  end

  defp to_interned_callstacks(map) do
    Enum.map(map, fn {frame_ids, iid} -> %{iid: iid, frame_ids: frame_ids} end)
  end
end
