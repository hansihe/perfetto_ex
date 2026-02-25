defmodule Perfetto.ExUnitWarnFormatter do
  @moduledoc """
  An ExUnit formatter that warns about potentially problematic test patterns.

  Detects and warns about:

    * Tests that exceed a configurable execution time threshold
    * Test modules that exceed a configurable execution time threshold
    * Tests that spawn more than a configurable number of child processes
    * Tests that call `Process.sleep/1` or `:timer.sleep/1` with a non-zero argument

  ## Usage

      ExUnit.start(formatters: [ExUnit.CLIFormatter, Perfetto.ExUnitWarnFormatter])

  ## Configuration

      config :perfetto, Perfetto.ExUnitWarnFormatter,
        max_test_duration_ms: 5_000,
        max_module_duration_ms: 30_000,
        max_child_processes: 50,
        warn_on_sleep: true

  All thresholds are optional; set to `nil` or `false` to disable a specific check.

  The spawn count and sleep detection checks use `:erlang.trace` under the hood.
  Only one BEAM tracer can be active per flag set, so this formatter cannot run
  simultaneously with `Perfetto.ExUnitFormatter`.
  """

  use GenServer

  alias Perfetto.ExUnitWarnFormatter.Collector

  @default_config %{
    max_test_duration_ms: nil,
    max_module_duration_ms: nil,
    max_child_processes: nil,
    warn_on_sleep: true
  }

  @impl true
  def init(_opts) do
    config = read_config()

    {:ok,
     %{
       config: config,
       collector: nil,
       module_start_times: %{},
       warnings: []
     }}
  end

  @impl true
  def handle_cast({:suite_started, _opts}, state) do
    needs_tracing = state.config.warn_on_sleep || state.config.max_child_processes

    collector =
      if needs_tracing do
        {:ok, pid} = Collector.start_link(config: state.config)
        pid
      end

    {:noreply, %{state | collector: collector, warnings: [], module_start_times: %{}}}
  end

  def handle_cast({:module_started, test_module}, state) do
    start_times =
      Map.put(state.module_start_times, test_module.name, System.monotonic_time(:microsecond))

    {:noreply, %{state | module_start_times: start_times}}
  end

  def handle_cast({:test_finished, test}, state) do
    if test_ran?(test) do
      warnings = check_test(test, state)
      emit_warnings(warnings)
      {:noreply, %{state | warnings: warnings ++ state.warnings}}
    else
      {:noreply, state}
    end
  end

  def handle_cast({:module_finished, test_module}, state) do
    warnings = check_module(test_module, state)
    emit_warnings(warnings)
    start_times = Map.delete(state.module_start_times, test_module.name)
    {:noreply, %{state | warnings: warnings ++ state.warnings, module_start_times: start_times}}
  end

  def handle_cast({:suite_finished, _times_us}, state) do
    if state.collector, do: Collector.stop(state.collector)

    if state.warnings != [] do
      count = length(state.warnings)

      IO.puts(
        :stderr,
        "\n#{IO.ANSI.yellow()}--- Test Warnings (#{count}) ---#{IO.ANSI.reset()}"
      )

      for w <- Enum.reverse(state.warnings) do
        IO.puts(:stderr, "  #{format_warning(w)}")
      end
    end

    {:noreply, %{state | collector: nil}}
  end

  def handle_cast(_msg, state), do: {:noreply, state}

  @impl true
  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %{collector: pid}) when is_pid(pid) do
    try do
      Collector.stop(pid)
    catch
      :exit, _ -> :ok
    end
  end

  def terminate(_reason, _state), do: :ok

  # --- Check helpers ---

  defp test_ran?(test) do
    test.state == nil or match?({:failed, _}, test.state)
  end

  defp check_test(test, state) do
    warnings = check_test_duration(test, state.config)

    if state.collector do
      test_key = {test.module, test.name}
      data = Collector.get_test_data(state.collector, test_key)
      warnings = check_spawn_count(test, data, state.config, warnings)
      check_sleep_calls(test, data, state.config, warnings)
    else
      warnings
    end
  end

  defp check_test_duration(test, config) do
    if config.max_test_duration_ms && test.time do
      duration_ms = div(test.time, 1000)

      if duration_ms > config.max_test_duration_ms do
        [{:slow_test, test_label(test), duration_ms, config.max_test_duration_ms}]
      else
        []
      end
    else
      []
    end
  end

  defp check_spawn_count(test, data, config, warnings) do
    if config.max_child_processes && data.spawn_count > config.max_child_processes do
      [
        {:too_many_spawns, test_label(test), data.spawn_count, config.max_child_processes}
        | warnings
      ]
    else
      warnings
    end
  end

  defp check_sleep_calls(test, data, config, warnings) do
    if config.warn_on_sleep do
      Enum.reduce(data.sleep_calls, warnings, fn sleep, acc ->
        [{:sleep_call, test_label(test), sleep.mfa, sleep.arg} | acc]
      end)
    else
      warnings
    end
  end

  defp check_module(test_module, state) do
    if state.config.max_module_duration_ms do
      case Map.get(state.module_start_times, test_module.name) do
        nil ->
          []

        start_time ->
          elapsed_us = System.monotonic_time(:microsecond) - start_time
          duration_ms = div(elapsed_us, 1000)

          if duration_ms > state.config.max_module_duration_ms do
            [
              {:slow_module, inspect(test_module.name), duration_ms,
               state.config.max_module_duration_ms}
            ]
          else
            []
          end
      end
    else
      []
    end
  end

  # --- Formatting ---

  defp emit_warnings(warnings) do
    for w <- warnings do
      IO.puts(:stderr, "#{IO.ANSI.yellow()}warning:#{IO.ANSI.reset()} #{format_warning(w)}")
    end
  end

  defp format_warning({:slow_test, label, duration_ms, threshold_ms}) do
    "#{label} took #{duration_ms}ms (threshold: #{threshold_ms}ms)"
  end

  defp format_warning({:slow_module, label, duration_ms, threshold_ms}) do
    "module #{label} took #{duration_ms}ms (threshold: #{threshold_ms}ms)"
  end

  defp format_warning({:too_many_spawns, label, count, threshold}) do
    "#{label} spawned #{count} child processes (threshold: #{threshold})"
  end

  defp format_warning({:sleep_call, label, {m, f, a}, arg}) do
    "#{label} calls #{format_mfa(m, f, a)} with argument #{inspect(arg)}"
  end

  defp test_label(test) do
    name = test.name |> Atom.to_string() |> String.replace_prefix("test ", "")
    "#{inspect(test.module)} #{name}"
  end

  defp format_mfa(m, f, a) do
    mod_str =
      case Atom.to_string(m) do
        "Elixir." <> rest -> rest
        erlang_mod -> ":" <> erlang_mod
      end

    "#{mod_str}.#{f}/#{a}"
  end

  # --- Configuration ---

  defp read_config do
    app_config = Application.get_env(:perfetto, __MODULE__, [])

    %{
      max_test_duration_ms:
        Keyword.get(app_config, :max_test_duration_ms, @default_config.max_test_duration_ms),
      max_module_duration_ms:
        Keyword.get(app_config, :max_module_duration_ms, @default_config.max_module_duration_ms),
      max_child_processes:
        Keyword.get(app_config, :max_child_processes, @default_config.max_child_processes),
      warn_on_sleep: Keyword.get(app_config, :warn_on_sleep, @default_config.warn_on_sleep)
    }
  end
end
