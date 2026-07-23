defmodule RabbitMQStream.ConnectionPool do
  @moduledoc """
  Behaviour for supplying connections to Super{Producer,Consumer} partitions.

  The library NEVER implements this — the caller provides a pool. This keeps the
  client agnostic to any pooling library (poolboy / NimblePool / a plain
  supervised set are all valid implementations).

  A `connection:` option given as a plain `GenServer.server()` is wrapped by
  `RabbitMQStream.ConnectionPool.Single`, so existing callers are unaffected.
  """
  @type pool_ref :: term()
  @type key :: term()

  @callback checkout_connection(pool_ref, key) :: {:ok, GenServer.server()} | {:error, term}
  @callback checkin_connection(pool_ref, GenServer.server()) :: :ok
end
