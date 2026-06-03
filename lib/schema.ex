defmodule Perfetto.Schema do
  use PB.Schema, descriptor: "protos/perfetto_trace.binpb"
end
