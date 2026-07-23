defmodule RabbitMQStream.ConnectionPool.Single do
  @moduledoc """
  Trivial pool wrapping one connection. `pool_ref` is `{:single, server}`.
  Used to normalize a plain `connection:` option into the pool interface.
  """
  @behaviour RabbitMQStream.ConnectionPool

  @impl true
  def checkout_connection({:single, server}, _key), do: {:ok, server}

  @impl true
  def checkin_connection({:single, _server}, _connection), do: :ok
end
