defmodule Perfetto.ExUnitWarnFormatter.Collector do
  @moduledoc false

  # Receives `:erlang.trace` messages to detect:
  #   - Process spawns per test (for spawn count warnings)
  #   - Process.sleep/1 and :timer.sleep/1 calls with non-zero args
  #
  # Runs as a separate process from the formatter so high-volume trace messages
  # don't queue behind ExUnit event casts.

  use GenServer

  require Logger

  # --- Public API ---

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  @doc """
  Returns trace data for a finished test and clears it from the collector.

  The synchronous call ensures all trace messages received before the call
  are processed first (mailbox ordering guarantee).
  """
  def get_test_data(collector, test_key) do
    GenServer.call(collector, {:get_test_data, test_key}, :infinity)
  end

  @doc """
  Tears down tracing and stops the collector.
  """
  def stop(collector) do
    GenServer.call(collector, :stop, :infinity)
  end

  # --- Callbacks ---

  @impl true
  def init(opts) do
    config = Keyword.fetch!(opts, :config)

    state = %{
      config: config,
      # PID -> {module, test_name} mapping for test processes and their children
      pid_to_test: %{},
      # child_pid -> parent_pid
      spawn_tree: %{},
      # {module, test_name} -> integer count of spawned child processes
      test_spawn_counts: %{},
      # list of %{test_key: {mod, name}, mfa: {m, f, a}, arg: term}
      sleep_calls: []
    }

    setup_tracing(config)
    {:ok, state}
  end

  @impl true
  def handle_call({:get_test_data, test_key}, _from, state) do
    spawn_count = Map.get(state.test_spawn_counts, test_key, 0)
    sleep_calls = Enum.filter(state.sleep_calls, fn s -> s.test_key == test_key end)

    data = %{spawn_count: spawn_count, sleep_calls: sleep_calls}

    # Clean up data for this test to avoid unbounded memory growth
    state = %{
      state
      | test_spawn_counts: Map.delete(state.test_spawn_counts, test_key),
        sleep_calls: Enum.reject(state.sleep_calls, fn s -> s.test_key == test_key end)
    }

    {:reply, data, state}
  end

  def handle_call(:stop, _from, state) do
    teardown_tracing()
    {:stop, :normal, :ok, state}
  end

  # --- Trace message handlers ---

  @impl true
  # exec_test/2 call with test struct as message — maps PID to test
  def handle_info(
        {:trace_ts, pid, :call, {ExUnit.Runner, :exec_test, _args}, test_struct, _ts},
        state
      ) do
    test_module = Map.get(test_struct, :module)
    test_name = Map.get(test_struct, :name)
    test_key = {test_module, test_name}

    pid_to_test = Map.put(state.pid_to_test, pid, test_key)
    {:noreply, %{state | pid_to_test: pid_to_test}}
  end

  # Process.sleep/1 call with argument captured as message
  def handle_info(
        {:trace_ts, pid, :call, {Process, :sleep, [_arg]}, arg_value, _ts},
        state
      ) do
    handle_sleep_call(pid, {Process, :sleep, 1}, arg_value, state)
  end

  # :timer.sleep/1 call with argument captured as message
  def handle_info(
        {:trace_ts, pid, :call, {:timer, :sleep, [_arg]}, arg_value, _ts},
        state
      ) do
    handle_sleep_call(pid, {:timer, :sleep, 1}, arg_value, state)
  end

  # Process spawn event
  def handle_info({:trace_ts, parent_pid, :spawn, child_pid, _mfa, _ts}, state) do
    spawn_tree = Map.put(state.spawn_tree, child_pid, parent_pid)

    # Resolve which test this spawn belongs to
    test_key = resolve_test_for_pid(parent_pid, state.pid_to_test, spawn_tree)

    {test_spawn_counts, pid_to_test} =
      if test_key do
        counts = Map.update(state.test_spawn_counts, test_key, 1, &(&1 + 1))
        # Cache the child -> test association for fast future lookups
        pids = Map.put_new(state.pid_to_test, child_pid, test_key)
        {counts, pids}
      else
        {state.test_spawn_counts, state.pid_to_test}
      end

    {:noreply,
     %{
       state
       | spawn_tree: spawn_tree,
         test_spawn_counts: test_spawn_counts,
         pid_to_test: pid_to_test
     }}
  end

  # Ignore all other trace messages
  def handle_info({:trace_ts, _, _, _, _, _}, state), do: {:noreply, state}
  def handle_info({:trace_ts, _, _, _, _}, state), do: {:noreply, state}
  def handle_info(_msg, state), do: {:noreply, state}

  # --- Internal helpers ---

  defp handle_sleep_call(pid, mfa, arg_value, state) do
    if arg_value != 0 do
      test_key = resolve_test_for_pid(pid, state.pid_to_test, state.spawn_tree)

      if test_key do
        sleep = %{test_key: test_key, mfa: mfa, arg: arg_value}
        {:noreply, %{state | sleep_calls: [sleep | state.sleep_calls]}}
      else
        {:noreply, state}
      end
    else
      {:noreply, state}
    end
  end

  defp resolve_test_for_pid(pid, pid_to_test, spawn_tree) do
    resolve_test_for_pid(pid, pid_to_test, spawn_tree, MapSet.new())
  end

  defp resolve_test_for_pid(pid, pid_to_test, spawn_tree, visited) do
    case Map.get(pid_to_test, pid) do
      nil ->
        if MapSet.member?(visited, pid) do
          nil
        else
          case Map.get(spawn_tree, pid) do
            nil ->
              nil

            parent ->
              resolve_test_for_pid(parent, pid_to_test, spawn_tree, MapSet.put(visited, pid))
          end
        end

      test_key ->
        test_key
    end
  end

  # --- Tracing setup/teardown ---

  defp setup_tracing(config) do
    try do
      # Trace exec_test/2 to map PIDs to tests — test struct is arg 1
      try_trace_pattern(
        {ExUnit.Runner, :exec_test, 2},
        [{[:"$1", :_], [], [{:message, :"$1"}]}]
      )

      # Trace sleep calls if warn_on_sleep is enabled
      if config.warn_on_sleep do
        :erlang.trace_pattern(
          {Process, :sleep, 1},
          [{[:"$1"], [], [{:message, :"$1"}]}],
          []
        )

        :erlang.trace_pattern(
          {:timer, :sleep, 1},
          [{[:"$1"], [], [{:message, :"$1"}]}],
          []
        )
      end

      trace_flags = [:call, :set_on_spawn, :monotonic_timestamp, {:tracer, self()}]

      # Add :procs flag if we need spawn tracking
      trace_flags =
        if config.max_child_processes do
          [:procs | trace_flags]
        else
          trace_flags
        end

      :erlang.trace(:all, true, trace_flags)
    rescue
      e ->
        Logger.warning(
          "Perfetto.ExUnitWarnFormatter.Collector: failed to set up tracing: #{inspect(e)}"
        )
    end
  end

  defp teardown_tracing do
    try do
      :erlang.trace(:all, false, [:call, :procs])
      :erlang.trace_pattern({ExUnit.Runner, :exec_test, 2}, false, [:local])
      :erlang.trace_pattern({Process, :sleep, 1}, false, [])
      :erlang.trace_pattern({:timer, :sleep, 1}, false, [])
    rescue
      _ -> :ok
    end
  end

  defp try_trace_pattern({m, f, a}, match_spec) do
    case :erlang.trace_pattern({m, f, a}, match_spec, [:local]) do
      0 -> :skip
      n -> n
    end
  rescue
    _ -> :skip
  end
end
