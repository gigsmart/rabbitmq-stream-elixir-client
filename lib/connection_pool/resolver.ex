defmodule RabbitMQStream.ConnectionPool.Resolver do
  @moduledoc false
  alias RabbitMQStream.ConnectionPool.Single

  @doc """
  Normalize a `connection:` option into `{pool_module, pool_ref}`.

  A `{module, ref}` tuple whose `module` implements the `RabbitMQStream.ConnectionPool`
  behaviour (exports `checkout_connection/2`) is treated as an explicit pool and passed
  through. ANY other value — including plain `GenServer.server()` names such as
  `{:global, name}` or `{name, node}` — is treated as a single connection and wrapped
  in `Single`. (Discriminating by behaviour, not by tuple shape, is what keeps those
  legitimate `GenServer.server()` 2-tuple forms working.)
  """
  @spec resolve(term) :: {module, term}
  def resolve({module, _ref} = pool) when is_atom(module) do
    if pool_module?(module), do: pool, else: {Single, {:single, pool}}
  end

  def resolve(server), do: {Single, {:single, server}}

  defp pool_module?(module) do
    Code.ensure_loaded?(module) and function_exported?(module, :checkout_connection, 2)
  end
end
