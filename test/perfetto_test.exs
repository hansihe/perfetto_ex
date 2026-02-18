defmodule PerfettoTest do
  use ExUnit.Case

  test "encode a basic trace with slices and counters" do
    root_track = 1
    counter_track = 2

    packets = [
      Perfetto.describe_slice_track(root_track, "my_process"),
      Perfetto.describe_counter_track(counter_track, "memory",
        parent_uuid: root_track,
        unit: :size_bytes
      ),
      Perfetto.begin_slice(root_track, 1000, name: "work", counters: [{counter_track, 4096}]),
      Perfetto.end_slice(root_track, 2000, counters: [{counter_track, 8192}]),
      Perfetto.instant(root_track, 2500, name: "checkpoint"),
      Perfetto.counter(counter_track, 3000, 16384)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    assert length(decoded.packet) == 6

    [desc1, desc2 | events] = decoded.packet

    # Track descriptors
    assert {:track_descriptor, %{uuid: 1, static_or_dynamic_name: {:name, "my_process"}}} =
             desc1.data

    assert {:track_descriptor,
            %{
              uuid: 2,
              parent_uuid: 1,
              static_or_dynamic_name: {:name, "memory"},
              counter: %{unit: :UNIT_SIZE_BYTES}
            }} = desc2.data

    # Slice begin
    [begin_pkt, end_pkt, instant_pkt, counter_pkt] = events
    assert begin_pkt.timestamp == 1000

    assert {:track_event,
            %{
              type: :TYPE_SLICE_BEGIN,
              track_uuid: 1,
              name_field: {:name, "work"},
              extra_counter_track_uuids: [2],
              extra_counter_values: [4096]
            }} = begin_pkt.data

    # Slice end
    assert end_pkt.timestamp == 2000
    assert {:track_event, %{type: :TYPE_SLICE_END, track_uuid: 1}} = end_pkt.data

    # Instant
    assert instant_pkt.timestamp == 2500
    assert {:track_event, %{type: :TYPE_INSTANT, name_field: {:name, "checkpoint"}}} = instant_pkt.data

    # Counter
    assert counter_pkt.timestamp == 3000

    assert {:track_event,
            %{type: :TYPE_COUNTER, track_uuid: 2, counter_value_field: {:counter_value, 16384}}} =
             counter_pkt.data
  end

  test "counter with float value" do
    packets = [
      Perfetto.describe_counter_track(1, "latency", unit: :time_ns),
      Perfetto.counter(1, 1000, 3.14)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, counter_pkt] = decoded.packet
    assert {:track_event, %{counter_value_field: {:double_counter_value, 3.14}}} = counter_pkt.data
  end

  test "begin_slice with flow_ids" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "request", flow_ids: [42, 43]),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, %{flow_ids: [42, 43]}} = begin_pkt.data
  end

  test "end_slice with flow_ids and terminating_flow_ids" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "request"),
      Perfetto.end_slice(1, 2000, flow_ids: [10], terminating_flow_ids: [20, 21])
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, _begin_pkt, end_pkt] = decoded.packet
    assert {:track_event, %{flow_ids: [10], terminating_flow_ids: [20, 21]}} = end_pkt.data
  end

  test "begin_slice with terminating_flow_ids" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "handler", terminating_flow_ids: [99]),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, %{terminating_flow_ids: [99]}} = begin_pkt.data
  end

  test "nested tracks via parent_uuid" do
    packets = [
      Perfetto.describe_slice_track(1, "root"),
      Perfetto.describe_slice_track(2, "child", parent_uuid: 1)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [root, child] = decoded.packet
    assert {:track_descriptor, %{uuid: 1}} = root.data
    assert {:track_descriptor, %{uuid: 2, parent_uuid: 1}} = child.data
  end
end
