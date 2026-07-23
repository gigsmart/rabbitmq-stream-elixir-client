defmodule RabbitMQStreamTest.ConnectionPool do
  use ExUnit.Case, async: true

  alias RabbitMQStream.ConnectionPool.Single

  test "single adapter always returns its wrapped server, ignoring the key" do
    assert {:ok, :my_conn} = Single.checkout_connection({:single, :my_conn}, "0")
    assert {:ok, :my_conn} = Single.checkout_connection({:single, :my_conn}, "7")
  end

  test "single adapter checkin is a no-op :ok" do
    assert :ok = Single.checkin_connection({:single, :my_conn}, :my_conn)
  end
end
