defmodule Perfetto.ExUnitWarnFormatterTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  defp start_formatter(config \\ []) do
    # Set application config for the formatter
    prev = Application.get_env(:perfetto, Perfetto.ExUnitWarnFormatter)
    Application.put_env(:perfetto, Perfetto.ExUnitWarnFormatter, config)
    on_exit(fn -> Application.put_env(:perfetto, Perfetto.ExUnitWarnFormatter, prev || []) end)

    {:ok, pid} = GenServer.start_link(Perfetto.ExUnitWarnFormatter, [])
    GenServer.cast(pid, {:suite_started, %{}})
    # Let the collector start and set up tracing
    Process.sleep(50)
    pid
  end

  defp finish_suite(pid) do
    GenServer.cast(pid, {:suite_finished, %{}})
    Process.sleep(50)
    GenServer.stop(pid)
  end

  defp make_test(module, name, opts \\ []) do
    %{
      module: module,
      name: name,
      state: Keyword.get(opts, :state, nil),
      time: Keyword.get(opts, :time, 1000),
      tags: Keyword.get(opts, :tags, %{})
    }
  end

  defp make_module(name) do
    %{name: name}
  end

  # ---------------------------------------------------------------------------
  # 1. Duration warnings
  # ---------------------------------------------------------------------------

  describe "test duration warnings" do
    test "warns when test exceeds max_test_duration_ms" do
      pid = start_formatter(max_test_duration_ms: 1)

      mod = make_module(TestDuration.Slow)
      GenServer.cast(pid, {:module_started, mod})

      # time is in microseconds; 5000us = 5ms > 1ms threshold
      test = make_test(TestDuration.Slow, :"test slow test", time: 5_000)
      GenServer.cast(pid, {:test_started, test})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:test_finished, test})
          Process.sleep(50)
        end)

      assert stderr =~ "took 5ms"
      assert stderr =~ "threshold: 1ms"

      GenServer.cast(pid, {:module_finished, mod})
      finish_suite(pid)
    end

    test "does not warn when test is under threshold" do
      pid = start_formatter(max_test_duration_ms: 100)

      mod = make_module(TestDuration.Fast)
      GenServer.cast(pid, {:module_started, mod})

      # 5000us = 5ms < 100ms threshold
      test = make_test(TestDuration.Fast, :"test fast test", time: 5_000)
      GenServer.cast(pid, {:test_started, test})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:test_finished, test})
          Process.sleep(50)
        end)

      assert stderr == ""

      GenServer.cast(pid, {:module_finished, mod})
      finish_suite(pid)
    end

    test "does not warn for excluded tests" do
      pid = start_formatter(max_test_duration_ms: 1)

      mod = make_module(TestDuration.Excluded)
      GenServer.cast(pid, {:module_started, mod})

      test =
        make_test(TestDuration.Excluded, :"test excluded test",
          time: 999_999,
          state: {:excluded, "reason"}
        )

      GenServer.cast(pid, {:test_started, test})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:test_finished, test})
          Process.sleep(50)
        end)

      assert stderr == ""

      GenServer.cast(pid, {:module_finished, mod})
      finish_suite(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 2. Module duration warnings
  # ---------------------------------------------------------------------------

  describe "module duration warnings" do
    test "warns when module exceeds max_module_duration_ms" do
      pid = start_formatter(max_module_duration_ms: 1)

      mod = make_module(TestModule.Slow)
      GenServer.cast(pid, {:module_started, mod})

      # Simulate a slow module by sleeping
      Process.sleep(10)

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:module_finished, mod})
          Process.sleep(50)
        end)

      assert stderr =~ "module TestModule.Slow"
      assert stderr =~ "threshold: 1ms"

      finish_suite(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 3. Suite finished summary
  # ---------------------------------------------------------------------------

  describe "suite finished summary" do
    test "prints summary when there are warnings" do
      pid = start_formatter(max_test_duration_ms: 1)

      mod = make_module(TestSummary.Mod)
      GenServer.cast(pid, {:module_started, mod})

      test = make_test(TestSummary.Mod, :"test slow", time: 50_000)
      GenServer.cast(pid, {:test_started, test})
      # Capture and discard the inline warning
      capture_io(:stderr, fn ->
        GenServer.cast(pid, {:test_finished, test})
        Process.sleep(50)
      end)

      GenServer.cast(pid, {:module_finished, mod})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:suite_finished, %{}})
          Process.sleep(50)
        end)

      assert stderr =~ "Test Warnings (1)"
      assert stderr =~ "took 50ms"

      GenServer.stop(pid)
    end

    test "no summary when no warnings" do
      pid = start_formatter(max_test_duration_ms: 999_999)

      mod = make_module(TestSummary.Clean)
      GenServer.cast(pid, {:module_started, mod})

      test = make_test(TestSummary.Clean, :"test ok", time: 1_000)
      GenServer.cast(pid, {:test_started, test})

      capture_io(:stderr, fn ->
        GenServer.cast(pid, {:test_finished, test})
        Process.sleep(50)
      end)

      GenServer.cast(pid, {:module_finished, mod})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:suite_finished, %{}})
          Process.sleep(50)
        end)

      assert stderr == ""

      GenServer.stop(pid)
    end
  end

  # ---------------------------------------------------------------------------
  # 4. No tracing needed when only duration checks enabled
  # ---------------------------------------------------------------------------

  describe "no collector when tracing unnecessary" do
    test "works without collector for duration-only config" do
      pid = start_formatter(max_test_duration_ms: 1, warn_on_sleep: false)

      mod = make_module(TestNoCollector.Mod)
      GenServer.cast(pid, {:module_started, mod})

      test = make_test(TestNoCollector.Mod, :"test slow", time: 50_000)
      GenServer.cast(pid, {:test_started, test})

      stderr =
        capture_io(:stderr, fn ->
          GenServer.cast(pid, {:test_finished, test})
          Process.sleep(50)
        end)

      assert stderr =~ "took 50ms"

      GenServer.cast(pid, {:module_finished, mod})
      finish_suite(pid)
    end
  end
end
