defmodule RabbitMQStreamTest.ConnectionPoolResolver do
  use ExUnit.Case, async: true

  alias RabbitMQStream.ConnectionPool.Resolver
  alias RabbitMQStream.ConnectionPool.Single

  test "wraps a plain server module as a Single pool" do
    assert {Single, {:single, MyApp.Conn}} = Resolver.resolve(MyApp.Conn)
  end

  test "wraps a plain pid as a Single pool" do
    pid = self()
    assert {Single, {:single, ^pid}} = Resolver.resolve(pid)
  end

  test "passes an explicit {module, ref} tuple through unchanged" do
    assert {MyPool, :ref} = Resolver.resolve({MyPool, :ref})
  end
end
