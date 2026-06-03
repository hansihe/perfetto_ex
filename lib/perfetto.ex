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

  ## Sequence IDs

  All packets carry a `trusted_packet_sequence_id` that groups packets from a
  logical writer. Packets in the same sequence must be in timestamp order.
  Use different sequence IDs for independent tracks that may emit events
  out of order relative to each other. Interned data (see `Perfetto.Interner`)
  is scoped to a sequence.

  Pass `sequence_id: id` as an option to any function to override the default
  sequence ID of `1`, which is fine for simple single-writer cases.

  ## Debug Annotations

  Events accept a `:debug` option with arbitrary key-value data that will
  appear in the Perfetto UI as debug annotations. Values can be strings,
  integers, floats, booleans, atoms, nested maps/keyword lists, or lists:

      Perfetto.begin_slice(1, 1000,
        name: "request",
        debug: %{
          "user_id" => 123,
          "path" => "/api/users",
          "tags" => ["important", "v2"],
          "metadata" => %{"source" => "gateway"}
        }
      )
  """

  alias Perfetto.Schema

  @default_sequence_id 1

  @doc """
  Encodes a list of trace packets into Perfetto trace binary format.

  Returns `{:ok, iodata}` on success.
  """
  def encode(packets) when is_list(packets) do
    Schema.encode(%{packet: packets}, :"perfetto.protos.Trace")
  end

  @doc """
  Decodes a Perfetto trace binary into a map.

  Returns `{:ok, map}` on success.
  """
  def decode(binary) when is_binary(binary) do
    Schema.decode(binary, :"perfetto.protos.Trace")
  end

  @doc """
  Creates a TracePacket with a TrackDescriptor for a slice track.

  ## Options

    * `:parent_uuid` - UUID of the parent track
    * `:child_ordering` - ordering of child tracks: `:lexicographic`, `:chronological`, or `:explicit`
    * `:sibling_order_rank` - integer rank for explicit ordering (lower = earlier, only when parent uses `:explicit`)
  """
  def describe_slice_track(uuid, name, opts \\ []) do
    {sequence_id, opts} = Keyword.pop(opts, :sequence_id, @default_sequence_id)

    descriptor =
      %{uuid: uuid, static_or_dynamic_name: {:name, name}}
      |> put_opt(:parent_uuid, opts)
      |> put_child_ordering(opts)
      |> put_opt(:sibling_order_rank, opts)

    packet(%{data: {:track_descriptor, descriptor}}, sequence_id)
  end

  @doc """
  Creates a TracePacket with a TrackDescriptor for a counter track.

  ## Options

    * `:parent_uuid` - UUID of the parent track
    * `:unit` - one of `:time_ns`, `:count`, `:size_bytes`
  """
  def describe_counter_track(uuid, name, opts \\ []) do
    {sequence_id, opts} = Keyword.pop(opts, :sequence_id, @default_sequence_id)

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

    packet(%{data: {:track_descriptor, descriptor}}, sequence_id)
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
    * `:debug` - debug annotations as a map or keyword list (see "Debug Annotations" below)
  """
  def begin_slice(track_uuid, timestamp, opts \\ []) do
    {sequence_id, opts} = Keyword.pop(opts, :sequence_id, @default_sequence_id)

    event =
      %{type: :TYPE_SLICE_BEGIN, track_uuid: track_uuid}
      |> put_event_name(opts)
      |> put_counters(opts)
      |> put_flow_ids(opts)
      |> put_terminating_flow_ids(opts)
      |> put_callstack(opts)
      |> put_debug_annotations(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}}, sequence_id)
  end

  @doc """
  Creates a TracePacket with a TYPE_SLICE_END TrackEvent.

  ## Options

    * `:counters` - list of `{counter_track_uuid, value}` tuples for extra counter snapshots
    * `:flow_ids` - list of flow IDs
    * `:terminating_flow_ids` - list of flow IDs that terminate at this slice
    * `:callstack` - list of frame maps for inline callstack (see `Perfetto.Stacktrace`)
    * `:callstack_iid` - interned callstack ID (see `Perfetto.Interner`)
    * `:debug` - debug annotations as a map or keyword list (see "Debug Annotations" below)
  """
  def end_slice(track_uuid, timestamp, opts \\ []) do
    {sequence_id, opts} = Keyword.pop(opts, :sequence_id, @default_sequence_id)

    event =
      %{type: :TYPE_SLICE_END, track_uuid: track_uuid}
      |> put_counters(opts)
      |> put_flow_ids(opts)
      |> put_terminating_flow_ids(opts)
      |> put_callstack(opts)
      |> put_debug_annotations(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}}, sequence_id)
  end

  @doc """
  Creates a TracePacket with a TYPE_INSTANT TrackEvent.

  ## Options

    * `:name` - name of the instant event
    * `:flow_ids` - list of flow IDs
    * `:terminating_flow_ids` - list of flow IDs that terminate at this instant
    * `:callstack` - list of frame maps for inline callstack (see `Perfetto.Stacktrace`)
    * `:callstack_iid` - interned callstack ID (see `Perfetto.Interner`)
    * `:debug` - debug annotations as a map or keyword list (see "Debug Annotations" below)
  """
  def instant(track_uuid, timestamp, opts \\ []) do
    {sequence_id, opts} = Keyword.pop(opts, :sequence_id, @default_sequence_id)

    event =
      %{type: :TYPE_INSTANT, track_uuid: track_uuid}
      |> put_event_name(opts)
      |> put_flow_ids(opts)
      |> put_terminating_flow_ids(opts)
      |> put_callstack(opts)
      |> put_debug_annotations(opts)

    packet(%{timestamp: timestamp, data: {:track_event, event}}, sequence_id)
  end

  @doc """
  Creates a TracePacket with a TYPE_COUNTER TrackEvent.

  ## Options

    * `:sequence_id` - trusted packet sequence ID (default: `1`)
  """
  def counter(track_uuid, timestamp, value, opts \\ [])

  def counter(track_uuid, timestamp, value, opts) when is_integer(value) do
    sequence_id = Keyword.get(opts, :sequence_id, @default_sequence_id)

    event = %{
      type: :TYPE_COUNTER,
      track_uuid: track_uuid,
      counter_value_field: {:counter_value, value}
    }

    packet(%{timestamp: timestamp, data: {:track_event, event}}, sequence_id)
  end

  def counter(track_uuid, timestamp, value, opts) when is_float(value) do
    sequence_id = Keyword.get(opts, :sequence_id, @default_sequence_id)

    event = %{
      type: :TYPE_COUNTER,
      track_uuid: track_uuid,
      counter_value_field: {:double_counter_value, value}
    }

    packet(%{timestamp: timestamp, data: {:track_event, event}}, sequence_id)
  end

  # Wraps fields into a TracePacket with the sequence ID set.
  defp packet(fields, sequence_id) do
    Map.put(
      fields,
      :optional_trusted_packet_sequence_id,
      {:trusted_packet_sequence_id, sequence_id}
    )
  end

  defp put_opt(map, key, opts) do
    case Keyword.get(opts, key) do
      nil -> map
      value -> Map.put(map, key, value)
    end
  end

  @child_ordering_map %{
    lexicographic: :LEXICOGRAPHIC,
    chronological: :CHRONOLOGICAL,
    explicit: :EXPLICIT
  }

  defp put_child_ordering(descriptor, opts) do
    case Keyword.get(opts, :child_ordering) do
      nil -> descriptor
      ordering -> Map.put(descriptor, :child_ordering, Map.fetch!(@child_ordering_map, ordering))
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
        {float_counters, int_counters} =
          Enum.split_with(counters, fn {_uuid, v} -> is_float(v) end)

        event
        |> put_int_counters(int_counters)
        |> put_float_counters(float_counters)
    end
  end

  defp put_int_counters(event, []), do: event

  defp put_int_counters(event, counters) do
    {uuids, values} = Enum.unzip(counters)

    event
    |> Map.put(:extra_counter_track_uuids, uuids)
    |> Map.put(:extra_counter_values, values)
  end

  defp put_float_counters(event, []), do: event

  defp put_float_counters(event, counters) do
    {uuids, values} = Enum.unzip(counters)

    event
    |> Map.put(:extra_double_counter_track_uuids, uuids)
    |> Map.put(:extra_double_counter_values, values)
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
      {nil, nil} ->
        event

      {frames, nil} when is_list(frames) ->
        Map.put(event, :callstack_field, {:callstack, %{frames: frames}})

      {nil, iid} when is_integer(iid) ->
        Map.put(event, :callstack_field, {:callstack_iid, iid})
    end
  end

  defp put_debug_annotations(event, opts) do
    case Keyword.get(opts, :debug) do
      nil -> event
      annotations -> Map.put(event, :debug_annotations, build_debug_annotations(annotations))
    end
  end

  defp build_debug_annotations(entries) when is_map(entries) do
    Enum.map(entries, fn {k, v} -> debug_annotation(to_string(k), v) end)
  end

  defp build_debug_annotations(entries) when is_list(entries) do
    if Keyword.keyword?(entries) do
      Enum.map(entries, fn {k, v} -> debug_annotation(Atom.to_string(k), v) end)
    else
      Enum.map(entries, fn {k, v} -> debug_annotation(to_string(k), v) end)
    end
  end

  defp debug_annotation(name, value) when is_boolean(value) do
    %{name_field: {:name, name}, value: {:bool_value, value}}
  end

  defp debug_annotation(name, value) when is_integer(value) and value >= 0 do
    %{name_field: {:name, name}, value: {:uint_value, value}}
  end

  defp debug_annotation(name, value) when is_integer(value) do
    %{name_field: {:name, name}, value: {:int_value, value}}
  end

  defp debug_annotation(name, value) when is_float(value) do
    %{name_field: {:name, name}, value: {:double_value, value}}
  end

  defp debug_annotation(name, value) when is_binary(value) do
    %{name_field: {:name, name}, value: {:string_value, value}}
  end

  defp debug_annotation(name, value) when is_atom(value) do
    %{name_field: {:name, name}, value: {:string_value, Atom.to_string(value)}}
  end

  defp debug_annotation(name, value) when is_map(value) do
    %{
      name_field: {:name, name},
      dict_entries: build_debug_annotations(value)
    }
  end

  defp debug_annotation(name, value) when is_list(value) do
    if Keyword.keyword?(value) and value != [] do
      %{
        name_field: {:name, name},
        dict_entries: build_debug_annotations(value)
      }
    else
      %{
        name_field: {:name, name},
        array_values: Enum.map(value, &debug_annotation_value/1)
      }
    end
  end

  defp debug_annotation_value(value) when is_boolean(value), do: %{value: {:bool_value, value}}

  defp debug_annotation_value(value) when is_integer(value) and value >= 0,
    do: %{value: {:uint_value, value}}

  defp debug_annotation_value(value) when is_integer(value), do: %{value: {:int_value, value}}
  defp debug_annotation_value(value) when is_float(value), do: %{value: {:double_value, value}}
  defp debug_annotation_value(value) when is_binary(value), do: %{value: {:string_value, value}}

  defp debug_annotation_value(value) when is_atom(value),
    do: %{value: {:string_value, Atom.to_string(value)}}

  defp debug_annotation_value(value) when is_map(value) do
    %{dict_entries: build_debug_annotations(value)}
  end

  defp debug_annotation_value(value) when is_list(value) do
    if Keyword.keyword?(value) and value != [] do
      %{dict_entries: build_debug_annotations(value)}
    else
      %{array_values: Enum.map(value, &debug_annotation_value/1)}
    end
  end
end
