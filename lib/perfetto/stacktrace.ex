defmodule Perfetto.Stacktrace do
  @moduledoc """
  Helpers for converting stacktraces to Perfetto callstack frames.

  Perfetto inline callstacks expect frames ordered bottom-to-top (outermost caller first,
  innermost callee last). OTP stacktraces are the opposite (innermost first), so
  `from_otp/1` reverses them.

  ## Example

      stacktrace = [
        {MyApp.Worker, :do_work, 2, [file: ~c"lib/worker.ex", line: 42]},
        {MyApp.Server, :handle_call, 3, [file: ~c"lib/server.ex", line: 10]}
      ]

      frames = Perfetto.Stacktrace.from_otp(stacktrace)
      Perfetto.begin_slice(1, 1000, name: "work", callstack: frames)
  """

  @doc """
  Converts an OTP stacktrace to a list of Perfetto callstack frame maps.

  Each entry in the OTP stacktrace `{module, function, arity_or_args, location}`
  is converted to a map with `:function_name`, and optionally `:source_file`
  and `:line_number`.

  Frames are reversed to match Perfetto's bottom-to-top ordering.
  """
  def from_otp({:current_stacktrace, frames}), do: from_otp(frames)

  def from_otp(stacktrace) when is_list(stacktrace) do
    stacktrace
    |> Enum.map(&otp_entry_to_frame/1)
    |> Enum.reverse()
  end

  defp otp_entry_to_frame({module, function, arity_or_args, location}) do
    arity =
      case arity_or_args do
        a when is_integer(a) -> a
        args when is_list(args) -> length(args)
      end

    frame = %{function_name: "#{inspect(module)}.#{function}/#{arity}"}

    frame =
      case Keyword.get(location, :file) do
        nil -> frame
        file -> Map.put(frame, :source_file, List.to_string(file))
      end

    case Keyword.get(location, :line) do
      nil -> frame
      line -> Map.put(frame, :line_number, line)
    end
  end
end
