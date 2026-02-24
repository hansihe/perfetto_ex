defmodule Perfetto.ExUnitFormatterTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  # ---------------------------------------------------------------------------
  # 1. parse_trace_calls_env/1
  # ---------------------------------------------------------------------------

  describe "parse_trace_calls_env/1" do
    test "parses Elixir module MFA" do
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env("Process.sleep/1") ==
               [{Process, :sleep, 1}]
    end

    test "parses Erlang module MFA" do
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env(":timer.sleep/1") ==
               [{:timer, :sleep, 1}]
    end

    test "parses multi-part Elixir module" do
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env("MyApp.Mod.func/2") ==
               [{MyApp.Mod, :func, 2}]
    end

    test "parses multiple comma-separated entries" do
      result =
        Perfetto.ExUnitFormatter.parse_trace_calls_env("Process.sleep/1, :timer.sleep/1")

      assert result == [{Process, :sleep, 1}, {:timer, :sleep, 1}]
    end

    test "skips invalid entries with warning" do
      log =
        capture_log(fn ->
          result = Perfetto.ExUnitFormatter.parse_trace_calls_env("bad_entry, Process.sleep/1")
          assert result == [{Process, :sleep, 1}]
        end)

      assert log =~ "ignoring invalid trace_calls entry"
    end

    test "skips entry without arity" do
      log =
        capture_log(fn ->
          result = Perfetto.ExUnitFormatter.parse_trace_calls_env("Process.sleep")
          assert result == []
        end)

      assert log =~ "ignoring invalid trace_calls entry"
    end

    test "empty string returns empty list" do
      # Note: empty string is handled by read_trace_config before reaching
      # parse_trace_calls_env, but the function itself should handle it gracefully.
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env("") == []
    end
  end

  # ---------------------------------------------------------------------------
  # 2. End-to-end GenServer lifecycle
  # ---------------------------------------------------------------------------

  describe "GenServer lifecycle" do
    @tag :tmp_dir
    test "produces a valid decodable Perfetto trace", %{tmp_dir: tmp_dir} do
      output_path = Path.join(tmp_dir, "test_trace.pftrace")

      # Set env vars for this test
      System.put_env("PERFETTO_OUTPUT", output_path)
      System.put_env("PERFETTO_TRACE_CALLS", "")

      on_exit(fn ->
        System.delete_env("PERFETTO_OUTPUT")
        System.delete_env("PERFETTO_TRACE_CALLS")
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])

      # Simulate ExUnit event sequence
      GenServer.cast(pid, {:suite_started, %{}})

      test_module = %{name: Perfetto.ExUnitFormatterTest.FakeModule}
      GenServer.cast(pid, {:module_started, test_module})

      test_struct = %{
        module: Perfetto.ExUnitFormatterTest.FakeModule,
        name: :"test hello world",
        state: nil,
        time: 5000
      }

      GenServer.cast(pid, {:test_started, test_struct})
      Process.sleep(5)

      passed_test = %{test_struct | state: nil}
      GenServer.cast(pid, {:test_finished, passed_test})

      # A failed test
      failed_test_struct = %{
        module: Perfetto.ExUnitFormatterTest.FakeModule,
        name: :"test failing test",
        state: {:failed, %{}},
        time: 5000
      }

      GenServer.cast(pid, {:test_started, failed_test_struct})
      Process.sleep(5)
      GenServer.cast(pid, {:test_finished, failed_test_struct})

      # A skipped test
      skipped_test_struct = %{
        module: Perfetto.ExUnitFormatterTest.FakeModule,
        name: :"test skipped test",
        state: {:excluded, "reason"},
        time: 5000
      }

      GenServer.cast(pid, {:test_started, skipped_test_struct})
      Process.sleep(5)
      GenServer.cast(pid, {:test_finished, skipped_test_struct})

      GenServer.cast(pid, {:module_finished, test_module})
      GenServer.cast(pid, {:suite_finished, %{}})

      # Give the GenServer time to process all casts and write the file
      Process.sleep(50)

      assert File.exists?(output_path)

      binary = File.read!(output_path)
      assert {:ok, decoded} = Perfetto.decode(binary)
      assert is_list(decoded.packet)
      assert length(decoded.packet) > 0

      # Find track descriptors and track events
      descriptors =
        Enum.filter(decoded.packet, fn pkt ->
          match?({:track_descriptor, _}, pkt.data)
        end)

      events =
        Enum.filter(decoded.packet, fn pkt ->
          match?({:track_event, _}, pkt.data)
        end)

      # Should have at least: suite track + module track = 2 descriptors
      assert length(descriptors) >= 2

      # Should have at least: suite begin/end + module begin/end + 3 test begin/end = 10 events
      assert length(events) >= 10

      # Find slice names in the events
      slice_names =
        events
        |> Enum.flat_map(fn pkt ->
          {:track_event, event} = pkt.data

          case event do
            %{name_field: {:name, name}} -> [name]
            _ -> []
          end
        end)

      # Verify test name formatting through the output
      assert Enum.any?(slice_names, &(&1 == "hello world"))
      assert Enum.any?(slice_names, &(&1 == "FAIL: failing test"))
      assert Enum.any?(slice_names, &(&1 == "SKIP: skipped test"))

      # Suite track name should include the project name
      assert Enum.any?(slice_names, &String.starts_with?(&1, "ExUnit:"))

      # Module track should have the module name
      assert Enum.any?(slice_names, &(&1 =~ "FakeModule"))

      GenServer.stop(pid)
    end
  end
end
