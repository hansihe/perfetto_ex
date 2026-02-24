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

  test "begin_slice with inline callstack" do
    frames = [
      %{function_name: "MyApp.Worker.do_work/2", source_file: "lib/worker.ex", line_number: 42},
      %{function_name: "MyApp.Server.handle_call/3", source_file: "lib/server.ex", line_number: 10}
    ]

    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "work", callstack: frames),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, event} = begin_pkt.data
    assert {:callstack, %{frames: decoded_frames}} = event.callstack_field
    assert length(decoded_frames) == 2

    [f1, f2] = decoded_frames
    assert f1.function_name == "MyApp.Worker.do_work/2"
    assert f1.source_file == "lib/worker.ex"
    assert f1.line_number == 42
    assert f2.function_name == "MyApp.Server.handle_call/3"
  end

  test "instant with callstack" do
    frames = [%{function_name: "Foo.bar/0"}]

    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.instant(1, 1000, name: "event", callstack: frames)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, pkt] = decoded.packet
    assert {:track_event, event} = pkt.data
    assert {:callstack, %{frames: [%{function_name: "Foo.bar/0"}]}} = event.callstack_field
  end

  test "Perfetto.Stacktrace.from_otp/1 converts OTP stacktrace" do
    otp_stacktrace = [
      {MyApp.Worker, :do_work, 2, [file: ~c"lib/worker.ex", line: 42]},
      {MyApp.Server, :handle_call, 3, [file: ~c"lib/server.ex", line: 10]},
      {:erlang, :apply, 3, []}
    ]

    frames = Perfetto.Stacktrace.from_otp(otp_stacktrace)

    # Reversed: outermost first
    assert length(frames) == 3
    assert [f1, f2, f3] = frames
    assert f1.function_name == ":erlang.apply/3"
    refute Map.has_key?(f1, :source_file)
    refute Map.has_key?(f1, :line_number)
    assert f2.function_name == "MyApp.Server.handle_call/3"
    assert f2.source_file == "lib/server.ex"
    assert f2.line_number == 10
    assert f3.function_name == "MyApp.Worker.do_work/2"
    assert f3.source_file == "lib/worker.ex"
    assert f3.line_number == 42
  end

  test "Perfetto.Stacktrace.from_otp/1 with args instead of arity" do
    otp_stacktrace = [
      {MyApp.Worker, :do_work, [:arg1, :arg2], [file: ~c"lib/worker.ex", line: 42]}
    ]

    frames = Perfetto.Stacktrace.from_otp(otp_stacktrace)
    assert [%{function_name: "MyApp.Worker.do_work/2"}] = frames
  end

  test "roundtrip: OTP stacktrace through encode/decode" do
    otp_stacktrace = [
      {MyApp.Worker, :do_work, 2, [file: ~c"lib/worker.ex", line: 42]},
      {MyApp.Server, :handle_call, 3, [file: ~c"lib/server.ex", line: 10]}
    ]

    frames = Perfetto.Stacktrace.from_otp(otp_stacktrace)

    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "work", callstack: frames),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, event} = begin_pkt.data
    assert {:callstack, %{frames: decoded_frames}} = event.callstack_field

    # Bottom-to-top: server first, then worker
    assert [server_frame, worker_frame] = decoded_frames
    assert server_frame.function_name == "MyApp.Server.handle_call/3"
    assert worker_frame.function_name == "MyApp.Worker.do_work/2"
    assert worker_frame.line_number == 42
  end

  test "begin_slice with interned callstack_iid" do
    frames = [
      %{function_name: "MyApp.Worker.do_work/2", source_file: "lib/worker.ex", line_number: 42},
      %{function_name: "MyApp.Server.handle_call/3", source_file: "lib/server.ex", line_number: 10}
    ]

    interner = Perfetto.Interner.new()
    {cs_iid, interner} = Perfetto.Interner.intern_callstack(interner, frames)

    packets = [
      Perfetto.Interner.to_packet(interner),
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "work", callstack_iid: cs_iid),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [interned_pkt, _desc, begin_pkt, _end_pkt] = decoded.packet

    # Verify interned data
    assert %{
             function_names: fn_names,
             source_paths: src_paths,
             frames: interned_frames,
             callstacks: [callstack]
           } = interned_pkt.interned_data

    assert length(fn_names) == 2
    assert length(src_paths) == 2
    assert length(interned_frames) == 2

    # Verify the event references the interned callstack
    assert {:track_event, event} = begin_pkt.data
    assert {:callstack_iid, ^cs_iid} = event.callstack_field
    assert callstack.iid == cs_iid
  end

  test "interner deduplicates shared frames and callstacks" do
    frames_a = [
      %{function_name: "Shared.common/0", source_file: "lib/shared.ex", line_number: 1},
      %{function_name: "A.specific/1", source_file: "lib/a.ex", line_number: 10}
    ]

    frames_b = [
      %{function_name: "Shared.common/0", source_file: "lib/shared.ex", line_number: 1},
      %{function_name: "B.specific/2", source_file: "lib/b.ex", line_number: 20}
    ]

    interner = Perfetto.Interner.new()
    {cs_iid_a, interner} = Perfetto.Interner.intern_callstack(interner, frames_a)
    {cs_iid_b, interner} = Perfetto.Interner.intern_callstack(interner, frames_b)

    # Different callstacks get different IIDs
    assert cs_iid_a != cs_iid_b

    # Re-interning the same callstack returns the same IID
    {cs_iid_a2, _interner} = Perfetto.Interner.intern_callstack(interner, frames_a)
    assert cs_iid_a == cs_iid_a2

    packet = Perfetto.Interner.to_packet(interner)
    interned = packet.interned_data

    # "Shared.common/0" and "lib/shared.ex" appear only once each
    assert length(interned.function_names) == 3
    assert length(interned.source_paths) == 3
    # Shared frame is deduplicated
    assert length(interned.frames) == 3
    assert length(interned.callstacks) == 2
  end

  test "interner with frames lacking source info" do
    frames = [%{function_name: ":erlang.apply/3"}]

    interner = Perfetto.Interner.new()
    {cs_iid, interner} = Perfetto.Interner.intern_callstack(interner, frames)
    assert cs_iid == 1

    packet = Perfetto.Interner.to_packet(interner)
    interned = packet.interned_data

    assert length(interned.source_paths) == 0
    assert [frame] = interned.frames
    assert frame.iid == 1
    assert frame.function_name_id == 1
    refute Map.has_key?(frame, :source_path_iid)
    refute Map.has_key?(frame, :line_number)
  end

  test "begin_slice with debug annotations" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000,
        name: "work",
        debug: %{
          "user_id" => 42,
          "path" => "/api/users",
          "score" => 3.14,
          "active" => true,
          "balance" => -10
        }
      ),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, event} = begin_pkt.data
    annotations = event.debug_annotations

    by_name = Map.new(annotations, fn a -> {elem(a.name_field, 1), a} end)

    assert %{value: {:uint_value, 42}} = by_name["user_id"]
    assert %{value: {:string_value, "/api/users"}} = by_name["path"]
    assert %{value: {:double_value, 3.14}} = by_name["score"]
    assert %{value: {:bool_value, true}} = by_name["active"]
    assert %{value: {:int_value, -10}} = by_name["balance"]
  end

  test "debug annotations with nested map and array" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000,
        name: "work",
        debug: %{
          "tags" => ["important", "v2"],
          "metadata" => %{"source" => "gateway", "priority" => 1}
        }
      ),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, event} = begin_pkt.data
    annotations = event.debug_annotations

    by_name = Map.new(annotations, fn a -> {elem(a.name_field, 1), a} end)

    # Array values
    tags = by_name["tags"]
    assert [%{value: {:string_value, "important"}}, %{value: {:string_value, "v2"}}] = tags.array_values

    # Nested dict
    meta = by_name["metadata"]
    meta_by_name = Map.new(meta.dict_entries, fn a -> {elem(a.name_field, 1), a} end)
    assert %{value: {:string_value, "gateway"}} = meta_by_name["source"]
    assert %{value: {:uint_value, 1}} = meta_by_name["priority"]
  end

  test "debug annotations with keyword list" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000,
        name: "work",
        debug: [user_id: 42, status: :ok]
      ),
      Perfetto.end_slice(1, 2000)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, begin_pkt, _end_pkt] = decoded.packet
    assert {:track_event, event} = begin_pkt.data
    annotations = event.debug_annotations

    by_name = Map.new(annotations, fn a -> {elem(a.name_field, 1), a} end)

    assert %{value: {:uint_value, 42}} = by_name["user_id"]
    assert %{value: {:string_value, "ok"}} = by_name["status"]
  end

  test "debug annotations on instant event" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.instant(1, 1000, name: "checkpoint", debug: %{"count" => 5})
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, pkt] = decoded.packet
    assert {:track_event, event} = pkt.data
    [annotation] = event.debug_annotations
    assert {:name, "count"} = annotation.name_field
    assert {:uint_value, 5} = annotation.value
  end

  test "debug annotations on end_slice" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "work"),
      Perfetto.end_slice(1, 2000, debug: %{"bytes_written" => 1024})
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [_desc, _begin_pkt, end_pkt] = decoded.packet
    assert {:track_event, event} = end_pkt.data
    [annotation] = event.debug_annotations
    assert {:name, "bytes_written"} = annotation.name_field
    assert {:uint_value, 1024} = annotation.value
  end

  test "custom sequence_id on begin_slice and end_slice" do
    packets = [
      Perfetto.describe_slice_track(1, "track"),
      Perfetto.begin_slice(1, 1000, name: "work", sequence_id: 42),
      Perfetto.end_slice(1, 2000, sequence_id: 42)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [desc, begin_pkt, end_pkt] = decoded.packet
    assert {:trusted_packet_sequence_id, 1} = desc.optional_trusted_packet_sequence_id
    assert {:trusted_packet_sequence_id, 42} = begin_pkt.optional_trusted_packet_sequence_id
    assert {:trusted_packet_sequence_id, 42} = end_pkt.optional_trusted_packet_sequence_id
  end

  test "custom sequence_id on describe_slice_track and describe_counter_track" do
    packets = [
      Perfetto.describe_slice_track(1, "track", sequence_id: 10),
      Perfetto.describe_counter_track(2, "mem", sequence_id: 20, unit: :size_bytes)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [desc1, desc2] = decoded.packet
    assert {:trusted_packet_sequence_id, 10} = desc1.optional_trusted_packet_sequence_id
    assert {:trusted_packet_sequence_id, 20} = desc2.optional_trusted_packet_sequence_id
  end

  test "custom sequence_id on counter" do
    packets = [
      Perfetto.counter(1, 1000, 42, sequence_id: 99),
      Perfetto.counter(1, 2000, 3.14, sequence_id: 99)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [int_pkt, float_pkt] = decoded.packet
    assert {:trusted_packet_sequence_id, 99} = int_pkt.optional_trusted_packet_sequence_id
    assert {:trusted_packet_sequence_id, 99} = float_pkt.optional_trusted_packet_sequence_id
  end

  test "custom sequence_id on instant" do
    packets = [
      Perfetto.instant(1, 1000, name: "event", sequence_id: 7)
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    [pkt] = decoded.packet
    assert {:trusted_packet_sequence_id, 7} = pkt.optional_trusted_packet_sequence_id
  end

  test "default sequence_id is 1" do
    packets = [
      Perfetto.begin_slice(1, 1000, name: "work"),
      Perfetto.end_slice(1, 2000),
      Perfetto.counter(1, 3000, 42),
      Perfetto.describe_slice_track(1, "track")
    ]

    assert {:ok, iodata} = Perfetto.encode(packets)
    bin = IO.iodata_to_binary(iodata)
    assert {:ok, decoded} = Perfetto.decode(bin)

    for pkt <- decoded.packet do
      assert {:trusted_packet_sequence_id, 1} = pkt.optional_trusted_packet_sequence_id
    end
  end

  test "Interner.to_packet/2 with custom sequence_id" do
    interner = Perfetto.Interner.new()
    frames = [%{function_name: "Foo.bar/0"}]
    {_cs_iid, interner} = Perfetto.Interner.intern_callstack(interner, frames)

    packet_default = Perfetto.Interner.to_packet(interner)
    assert {:trusted_packet_sequence_id, 1} = packet_default.optional_trusted_packet_sequence_id

    packet_custom = Perfetto.Interner.to_packet(interner, 55)
    assert {:trusted_packet_sequence_id, 55} = packet_custom.optional_trusted_packet_sequence_id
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
