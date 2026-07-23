defmodule RabbitMQStream.ConnectionPool.Resolver do
  @moduledoc false
  alias RabbitMQStream.ConnectionPool.Single

  @doc """
  Normalize a `connection:` option into `{pool_module, pool_ref}`.

  A `{module, ref}` tuple is treated as an explicit pool and passed through; any
  other value is treated as a plain connection server and wrapped in `Single`.
  """
  @spec resolve(term) :: {module, term}
  def resolve({module, _ref} = pool) when is_atom(module), do: pool
  def resolve(server), do: {Single, {:single, server}}
end
