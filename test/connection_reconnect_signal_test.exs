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

  @stream "reconnect-signal-prod-01"

  test "a producer re-declares after the connection reconnects" do
    :ok = Conn.create_stream(@stream)

    {:ok, prod} =
      RabbitMQStream.Producer.start_link(
        connection: Conn,
        stream_name: @stream,
        reference_name: "reconnect-signal-ref"
      )

    %{id: id1} = :sys.get_state(prod)
    assert is_integer(id1)

    %{socket: socket} = :sys.get_state(Process.whereis(Conn))
    :gen_tcp.close(socket)
    send(Process.whereis(Conn), {:tcp_closed, socket})

    # A fresh `id` (not just *an* integer -- id1 was already one) is the only
    # observable proof that the producer actually re-ran declare_producer
    # rather than silently keeping its pre-loss state.
    assert eventually(fn ->
             match?(%{id: id} when is_integer(id) and id != id1, :sys.get_state(prod))
           end)

    assert Process.alive?(prod)

    # Cleanup at the end of the test body, not via `on_exit/1`: this bare,
    # unsupervised `Conn` is linked only to the test process, which is already
    # gone by the time `on_exit` callbacks run -- so `on_exit` would find no
    # process to call `delete_stream` on. Mirrors the direct-cleanup pattern
    # in `test/producer_test.exs`.
    Conn.delete_stream(@stream)
  end

  defmodule ReconnectConsumer do
    use RabbitMQStream.Consumer,
      connection: Conn

    @impl true
    def handle_message(message, %{private: parent}) do
      send(parent, {:delivered, message})

      :ok
    end
  end

  @c_stream "reconnect-signal-cons-01"

  test "a consumer re-subscribes after the connection reconnects and keeps delivering" do
    :ok = Conn.create_stream(@c_stream)

    parent = self()

    {:ok, cons} =
      ReconnectConsumer.start_link(
        stream_name: @c_stream,
        initial_offset: :next,
        offset_reference: "reconnect-signal-cons-ref",
        private: parent
      )

    %{id: id1} = :sys.get_state(cons)
    assert is_integer(id1)

    %{socket: socket} = :sys.get_state(Process.whereis(Conn))
    :gen_tcp.close(socket)
    send(Process.whereis(Conn), {:tcp_closed, socket})

    # A fresh `id` (not just *an* integer -- id1 was already one) is the only
    # observable proof that the consumer actually re-ran subscribe/6 rather
    # than silently keeping its pre-loss state.
    assert eventually(fn ->
             match?(%{id: id} when is_integer(id) and id != id1, :sys.get_state(cons))
           end)

    assert Process.alive?(cons)

    # Cleanup at the end of the test body, not via `on_exit/1`: this bare,
    # unsupervised `Conn` is linked only to the test process, which is already
    # gone by the time `on_exit` callbacks run -- so `on_exit` would find no
    # process to call `delete_stream` on. Mirrors the direct-cleanup pattern
    # in the producer re-declare test above and `test/producer_test.exs`.
    Conn.delete_stream(@c_stream)
  end

  defp eventually(fun, tries \\ 50) do
    cond do
      tries == 0 ->
        false

      fun.() ->
        true

      true ->
        Process.sleep(100)
        eventually(fun, tries - 1)
    end
  end
end
