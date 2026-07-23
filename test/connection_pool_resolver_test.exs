defmodule RabbitMQStreamTest.ConnectionPoolResolver do
  use ExUnit.Case, async: true

  alias RabbitMQStream.ConnectionPool.Resolver
  alias RabbitMQStream.ConnectionPool.Single

  defmodule StubPool do
    @behaviour RabbitMQStream.ConnectionPool

    @impl true
    def checkout_connection(_ref, _key), do: {:ok, :conn}

    @impl true
    def checkin_connection(_ref, _conn), do: :ok
  end

  test "wraps a plain server module as a Single pool" do
    assert {Single, {:single, MyApp.Conn}} = Resolver.resolve(MyApp.Conn)
  end

  test "wraps a plain pid as a Single pool" do
    pid = self()
    assert {Single, {:single, ^pid}} = Resolver.resolve(pid)
  end

  test "passes an explicit {module, ref} tuple through unchanged when module implements the ConnectionPool behaviour" do
    assert {StubPool, :ref} = Resolver.resolve({StubPool, :ref})
  end

  test "regression: wraps a {:global, name} GenServer.server() instead of mistaking it for a pool" do
    assert {Single, {:single, {:global, :my_conn}}} = Resolver.resolve({:global, :my_conn})
  end

  test "regression: wraps a {name, node} GenServer.server() instead of mistaking it for a pool" do
    assert {Single, {:single, {:some_registered_name, :node1@host}}} =
             Resolver.resolve({:some_registered_name, :node1@host})
  end
end
