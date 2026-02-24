defmodule Perfetto do
  @moduledoc """
  Perfetto trace writer API.

  Provides functions to build Perfetto trace packets and encode them
  to the Perfetto protobuf wire format.

  ## Usage

      packets = [
        Perfetto.describe_slice_track(1, "my_track"),
        Perfetto.describe_counter_track(2, "memory", parent_uuid: 1, unit: :size_bytes),
        Perfetto.begin_slice(1, 1000, name: "work", counters: [{2, 4096}]),
        Perfetto.end_slice(1, 2000, counters: [{2, 8192}]),
        Perfetto.counter(2, 3000, 16384)
      ]

      {:ok, iodata} = Perfetto.encode(packets)
  """

  @perfetto_schema (
    "protos/perfetto_trace.binpb"
    |> File.read!()
    |> MiniPB.decode_descriptor_set!()
    |> MiniPB.compile()
  )

  @writer_seq_id 1

  @doc """
  Encodes a list of trace packets into Perfetto trace binary format.

  Returns `{:ok, iodata}` on success.
  """
  def encode(packets) when is_list(packets) do
    MiniPB.encode(@perfetto_schema, :"perfetto.protos.Trace", %{packet: packets})
  end

  @doc """
  Decodes a Perfetto trace binary into a map.

  Returns `{:ok, map}` on success.
  """
  def decode(binary) when is_binary(binary) do
    MiniPB.decode(@perfetto_schema, :"perfetto.protos.Trace", binary)
  end

  @doc """
  Creates a TracePacket with a TrackDescriptor for a slice track.

  ## Options

    * `:parent_uuid` - UUID of the parent track
  """
  def describe_slice_track(uuid, name, opts \\ []) do
    descriptor =
      %{uuid: uuid, static_or_dynamic_name: {:name, name}}
      |> put_opt(:parent_uuid, opts)

    packet(%{data: {:track_descriptor, descriptor}})
  end

  @doc """
  Creates a TracePacket with a TrackDescriptor for a counter track.

  ## Options

    * `:parent_uuid` - UUID of the parent track
    * `:unit` - one of `:time_ns`, `:count`, `:size_bytes`
  """
  def describe_counter_track(uuid, name, opts \\ []) do
    unit =
      case Keyword.get(opts, :unit) do
        nil -> :UNIT_UNSPECIFIED
        :time_ns -> :UNIT_TIME_NS
        :count -> :UNIT_COUNT
        :size_bytes -> :UNIT_SIZE_BYTES
      end

    descriptor =
      %{
        uuid: uuid,
        static_or_dynamic_name: {:name, name},
        counter: %{unit: unit}
      }
      |> put_opt(:parent_uuid, opts)

    packet(%{data: {:track_descriptor, descriptor}})
  end

  @doc """
  Creates a TracePacket with a TYPE_SLICE_BEGIN TrackEvent.

  ## Options

    * `:name` - name of the slice
    * `:counters` - list of `{counter_track_uuid, value}` tuples for extra counter snapshots
    * `:flow_ids` - list of flow IDs
    * `:terminating_flow_ids` - list of flow IDs that terminate at this slice
    * `:callstack` - list of frame maps for inline callstack (see `Perfetto.Stacktrace`)
    * `:callstack_iid` - interned callstack ID (see `Perfetto.Interner`)
  """
  def begin_slice(track_uuid, timestamp, opts \\ []) do
    event =
      %{type: :TYPE_SLICE_BEGIN, track_uuid: track_uuid}
      |> put_event_name(opts)
      |> put_counters(opts)
      |> put_flow_ids(opts)
      |> put_terminating_flow_ids(opts)
      |> put_callstack(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}})
  end

  @doc """
  Creates a TracePacket with a TYPE_SLICE_END TrackEvent.

  ## Options

    * `:counters` - list of `{counter_track_uuid, value}` tuples for extra counter snapshots
    * `:flow_ids` - list of flow IDs
    * `:terminating_flow_ids` - list of flow IDs that terminate at this slice
    * `:callstack` - list of frame maps for inline callstack (see `Perfetto.Stacktrace`)
    * `:callstack_iid` - interned callstack ID (see `Perfetto.Interner`)
  """
  def end_slice(track_uuid, timestamp, opts \\ []) do
    event =
      %{type: :TYPE_SLICE_END, track_uuid: track_uuid}
      |> put_counters(opts)
      |> put_flow_ids(opts)
      |> put_terminating_flow_ids(opts)
      |> put_callstack(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}})
  end

  @doc """
  Creates a TracePacket with a TYPE_INSTANT TrackEvent.

  ## Options

    * `:name` - name of the instant event
    * `:callstack` - list of frame maps for inline callstack (see `Perfetto.Stacktrace`)
    * `:callstack_iid` - interned callstack ID (see `Perfetto.Interner`)
  """
  def instant(track_uuid, timestamp, opts \\ []) do
    event =
      %{type: :TYPE_INSTANT, track_uuid: track_uuid}
      |> put_event_name(opts)
      |> put_callstack(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}})
  end

  @doc """
  Creates a TracePacket with a TYPE_COUNTER TrackEvent.
  """
  def counter(track_uuid, timestamp, value) when is_integer(value) do
    event = %{
      type: :TYPE_COUNTER,
      track_uuid: track_uuid,
      counter_value_field: {:counter_value, value}
    }

    packet(%{timestamp: timestamp, data: {:track_event, event}})
  end

  def counter(track_uuid, timestamp, value) when is_float(value) do
    event = %{
      type: :TYPE_COUNTER,
      track_uuid: track_uuid,
      counter_value_field: {:double_counter_value, value}
    }

    packet(%{timestamp: timestamp, data: {:track_event, event}})
  end

  # Wraps fields into a TracePacket with the sequence ID set.
  defp packet(fields) do
    Map.put(fields, :optional_trusted_packet_sequence_id, {:trusted_packet_sequence_id, @writer_seq_id})
  end

  defp put_opt(map, key, opts) do
    case Keyword.get(opts, key) do
      nil -> map
      value -> Map.put(map, key, value)
    end
  end

  defp put_event_name(event, opts) do
    case Keyword.get(opts, :name) do
      nil -> event
      name -> Map.put(event, :name_field, {:name, name})
    end
  end

  defp put_counters(event, opts) do
    case Keyword.get(opts, :counters) do
      nil ->
        event

      counters ->
        {uuids, values} = Enum.unzip(counters)

        event
        |> Map.put(:extra_counter_track_uuids, uuids)
        |> Map.put(:extra_counter_values, values)
    end
  end

  defp put_flow_ids(event, opts) do
    case Keyword.get(opts, :flow_ids) do
      nil -> event
      ids -> Map.put(event, :flow_ids, ids)
    end
  end

  defp put_terminating_flow_ids(event, opts) do
    case Keyword.get(opts, :terminating_flow_ids) do
      nil -> event
      ids -> Map.put(event, :terminating_flow_ids, ids)
    end
  end

  defp put_callstack(event, opts) do
    case {Keyword.get(opts, :callstack), Keyword.get(opts, :callstack_iid)} do
      {nil, nil} -> event
      {frames, nil} when is_list(frames) -> Map.put(event, :callstack_field, {:callstack, %{frames: frames}})
      {nil, iid} when is_integer(iid) -> Map.put(event, :callstack_field, {:callstack_iid, iid})
    end
  end
end
