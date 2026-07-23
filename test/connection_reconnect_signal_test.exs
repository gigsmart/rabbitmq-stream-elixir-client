defmodule RabbitMQStreamTest.ConnectionReconnectSignal do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule Conn do
    use RabbitMQStream.Connection
  end

  setup do
    {:ok, _} = Conn.start_link(host: "localhost", vhost: "/")
    :ok = Conn.connect()
    :ok
  end

  test "notifies reconnect listeners after a socket loss, never on first open" do
    parent = self()
    listener = spawn(fn -> loop(parent) end)
    :ok = RabbitMQStream.Connection.subscribe_reconnect(Conn, listener)

    # Registering against an already-open connection must NOT fire.
    refute_receive {:got, {:rabbitmq_stream, :reconnected}}, 300

    %{socket: socket} = :sys.get_state(Process.whereis(Conn))
    :gen_tcp.close(socket)
    send(Process.whereis(Conn), {:tcp_closed, socket})

    # After the in-place reconnect returns to :open, the listener is told.
    assert_receive {:got, {:rabbitmq_stream, :reconnected}}, 5_000
  end

  defp loop(parent) do
    receive do
      msg ->
        send(parent, {:got, msg})
        loop(parent)
    end
  end
end
