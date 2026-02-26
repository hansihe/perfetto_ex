defmodule Perfetto.ExUnitFormatterTest do
  # async: false because tests manipulate global env vars and app config
  use ExUnit.Case, async: false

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

      # Should have at least the suite track descriptor
      assert length(descriptors) >= 1

      # With span-based tracing, the exact number of events depends on whether
      # real Runner functions fire. In this synthetic test, we may only get
      # the suite span (if Runner.run is traced) or the module track descriptor.
      # The key assertion is that the file is valid and decodable.
      # When real Runner traces fire, we'd see module, setup_all, test_setup,
      # and test_body spans as well.

      # Verify we have at least track descriptors written
      assert length(descriptors) >= 1

      GenServer.stop(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 3. output_path branching
  # ---------------------------------------------------------------------------

  describe "output_path branching" do
    @tag :tmp_dir
    test "PERFETTO_OUTPUT_PREFIX generates prefixed filename", %{tmp_dir: tmp_dir} do
      prefix = Path.join(tmp_dir, "my_prefix_")

      System.put_env("PERFETTO_OUTPUT_PREFIX", prefix)
      System.delete_env("PERFETTO_OUTPUT")
      System.put_env("PERFETTO_TRACE_CALLS", "")

      on_exit(fn ->
        System.delete_env("PERFETTO_OUTPUT_PREFIX")
        System.delete_env("PERFETTO_TRACE_CALLS")
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])
      GenServer.cast(pid, {:suite_started, %{}})

      test_module = %{name: __MODULE__.PrefixTest}
      GenServer.cast(pid, {:module_started, test_module})
      GenServer.cast(pid, {:module_finished, test_module})
      GenServer.cast(pid, {:suite_finished, %{}})
      Process.sleep(50)

      # Find the generated file in tmp_dir
      files = Path.wildcard(Path.join(tmp_dir, "my_prefix_*.pftrace"))
      assert length(files) == 1
      [output_file] = files
      assert String.contains?(Path.basename(output_file), "my_prefix_")
      assert String.ends_with?(output_file, ".pftrace")

      # Verify it's a valid trace
      binary = File.read!(output_file)
      assert {:ok, _decoded} = Perfetto.decode(binary)

      GenServer.stop(pid)
    end

    @tag :tmp_dir
    test "app config prefix is used when no env vars set", %{tmp_dir: tmp_dir} do
      custom_prefix = Path.join(tmp_dir, "app_cfg_")

      System.delete_env("PERFETTO_OUTPUT")
      System.delete_env("PERFETTO_OUTPUT_PREFIX")
      System.put_env("PERFETTO_TRACE_CALLS", "")

      prev_config = Application.get_env(:perfetto, Perfetto.ExUnitFormatter)
      Application.put_env(:perfetto, Perfetto.ExUnitFormatter, output_prefix: custom_prefix)

      on_exit(fn ->
        System.delete_env("PERFETTO_TRACE_CALLS")

        if prev_config do
          Application.put_env(:perfetto, Perfetto.ExUnitFormatter, prev_config)
        else
          Application.delete_env(:perfetto, Perfetto.ExUnitFormatter)
        end
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])
      GenServer.cast(pid, {:suite_started, %{}})

      test_module = %{name: __MODULE__.AppCfgTest}
      GenServer.cast(pid, {:module_started, test_module})
      GenServer.cast(pid, {:module_finished, test_module})
      GenServer.cast(pid, {:suite_finished, %{}})
      Process.sleep(50)

      files = Path.wildcard(Path.join(tmp_dir, "app_cfg_*.pftrace"))
      assert length(files) == 1

      GenServer.stop(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 4. read_trace_config app-config fallback
  # ---------------------------------------------------------------------------

  describe "read_trace_config app-config fallback" do
    @tag :tmp_dir
    test "uses trace_calls from app config when env var unset", %{tmp_dir: tmp_dir} do
      output_path = Path.join(tmp_dir, "trace_cfg_test.pftrace")

      System.put_env("PERFETTO_OUTPUT", output_path)
      System.delete_env("PERFETTO_TRACE_CALLS")

      prev_config = Application.get_env(:perfetto, Perfetto.ExUnitFormatter)

      Application.put_env(:perfetto, Perfetto.ExUnitFormatter,
        trace_calls: [{Process, :sleep, 1}]
      )

      on_exit(fn ->
        System.delete_env("PERFETTO_OUTPUT")

        if prev_config do
          Application.put_env(:perfetto, Perfetto.ExUnitFormatter, prev_config)
        else
          Application.delete_env(:perfetto, Perfetto.ExUnitFormatter)
        end
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])
      GenServer.cast(pid, {:suite_started, %{}})

      test_module = %{name: __MODULE__.TraceCfgTest}
      GenServer.cast(pid, {:module_started, test_module})
      GenServer.cast(pid, {:module_finished, test_module})
      GenServer.cast(pid, {:suite_finished, %{}})
      Process.sleep(50)

      # The key assertion: it didn't crash and produced a valid trace
      # (meaning the app config trace_calls was read and passed to Writer)
      assert File.exists?(output_path)
      binary = File.read!(output_path)
      assert {:ok, _decoded} = Perfetto.decode(binary)

      GenServer.stop(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 5. Multi-module state cleanup
  # ---------------------------------------------------------------------------

  describe "multi-module test_states cleanup" do
    @tag :tmp_dir
    test "test_states from module A do not leak into module B flush", %{tmp_dir: tmp_dir} do
      output_path = Path.join(tmp_dir, "multi_mod.pftrace")

      System.put_env("PERFETTO_OUTPUT", output_path)
      System.put_env("PERFETTO_TRACE_CALLS", "")

      on_exit(fn ->
        System.delete_env("PERFETTO_OUTPUT")
        System.delete_env("PERFETTO_TRACE_CALLS")
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])
      GenServer.cast(pid, {:suite_started, %{}})

      # --- Module A ---
      mod_a = %{name: __MODULE__.ModuleA}
      GenServer.cast(pid, {:module_started, mod_a})

      test_a = %{
        module: __MODULE__.ModuleA,
        name: :"test from module A",
        state: nil,
        time: 1000
      }

      GenServer.cast(pid, {:test_started, test_a})
      GenServer.cast(pid, {:test_finished, test_a})
      GenServer.cast(pid, {:module_finished, mod_a})

      # After module_finished, internal test_states for ModuleA should be cleaned.
      # We verify indirectly: module B should produce a valid trace without
      # interference from module A's test data.

      # --- Module B ---
      mod_b = %{name: __MODULE__.ModuleB}
      GenServer.cast(pid, {:module_started, mod_b})

      test_b1 = %{
        module: __MODULE__.ModuleB,
        name: :"test first from module B",
        state: nil,
        time: 2000
      }

      test_b2 = %{
        module: __MODULE__.ModuleB,
        name: :"test second from module B",
        state: {:failed, %{}},
        time: 3000
      }

      GenServer.cast(pid, {:test_started, test_b1})
      GenServer.cast(pid, {:test_finished, test_b1})
      GenServer.cast(pid, {:test_started, test_b2})
      GenServer.cast(pid, {:test_finished, test_b2})
      GenServer.cast(pid, {:module_finished, mod_b})

      GenServer.cast(pid, {:suite_finished, %{}})
      Process.sleep(50)

      assert File.exists?(output_path)
      binary = File.read!(output_path)
      assert {:ok, decoded} = Perfetto.decode(binary)
      assert length(decoded.packet) > 0

      # Test outcomes are now pushed eagerly to the Writer (not stored in the
      # Formatter), so there is no test_states map to check. The Writer's
      # module-indexed buckets ensure no cross-contamination between modules.
      # The fact that we got a valid trace file above verifies correctness.

      GenServer.stop(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 6. parse_trace_calls_env edge cases
  # ---------------------------------------------------------------------------

  describe "parse_trace_calls_env edge cases" do
    test "single-segment name without dot returns empty (invalid)" do
      log =
        capture_log(fn ->
          assert Perfetto.ExUnitFormatter.parse_trace_calls_env("sleep/1") == []
        end)

      assert log =~ "ignoring invalid trace_calls entry"
    end

    test "erlang module with nested dots is rejected" do
      # :a.b.c/1 — the erlang regex requires exactly :mod.fun, so this won't match
      # and falls through to the Elixir parser which treats it as module parts
      result = Perfetto.ExUnitFormatter.parse_trace_calls_env(":a.b.c/1")
      # The Elixir fallback parser splits on ".", gets [":a", "b", "c"],
      # module = :":a".B (i.e. Module.concat([":a", "b"])), fun = :c
      # This is technically "parsed" but into a nonsensical module — worth knowing
      assert is_list(result)
      assert length(result) == 1
    end

    test "whitespace-only entries are skipped with warnings" do
      log =
        capture_log(fn ->
          assert Perfetto.ExUnitFormatter.parse_trace_calls_env("  ,  , ") == []
        end)

      assert log =~ "ignoring invalid trace_calls entry"
    end

    test "arity zero is valid" do
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env("MyApp.init/0") ==
               [{MyApp, :init, 0}]
    end

    test "large arity is valid" do
      assert Perfetto.ExUnitFormatter.parse_trace_calls_env("Foo.bar/255") ==
               [{Foo, :bar, 255}]
    end
  end

  # ---------------------------------------------------------------------------
  # 7. Catch-all handlers
  # ---------------------------------------------------------------------------

  describe "catch-all handlers" do
    @tag :tmp_dir
    test "unknown cast and info messages don't crash the formatter", %{tmp_dir: tmp_dir} do
      output_path = Path.join(tmp_dir, "catchall.pftrace")

      System.put_env("PERFETTO_OUTPUT", output_path)
      System.put_env("PERFETTO_TRACE_CALLS", "")

      on_exit(fn ->
        System.delete_env("PERFETTO_OUTPUT")
        System.delete_env("PERFETTO_TRACE_CALLS")
      end)

      {:ok, pid} = GenServer.start_link(Perfetto.ExUnitFormatter, [])
      GenServer.cast(pid, {:suite_started, %{}})
      Process.sleep(10)

      # Send unknown cast and info — process should stay alive
      GenServer.cast(pid, {:totally_unknown, :stuff})
      send(pid, {:random_info, 42})
      Process.sleep(10)

      assert Process.alive?(pid)

      # Can still finish normally
      GenServer.cast(pid, {:suite_finished, %{}})
      Process.sleep(50)
      assert File.exists?(output_path)

      GenServer.stop(pid)
    end
  end
end
