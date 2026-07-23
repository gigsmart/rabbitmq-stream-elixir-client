defmodule RabbitMQStreamTest.ConnectionReconnect do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule Conn do
    use RabbitMQStream.Connection
  end

  @stream "reconnect-test-01"

  setup do
    {:ok, _} = Conn.start_link(host: "localhost", vhost: "/")
    :ok = Conn.connect()

    # Register cleanup BEFORE creating the stream so a crash mid-setup can never
    # perpetuate a leaked stream into the next run.
    on_exit(fn ->
      try do
        Conn.delete_stream(@stream)
      catch
        _, _ -> :ok
      end

      try do
        Conn.stop()
      catch
        _, _ -> :ok
      end
    end)

    # Idempotent: drop any stream leaked by a previous aborted run, then recreate.
    Conn.delete_stream(@stream)
    :ok = Conn.create_stream(@stream)

    :ok
  end

  test "recovers to :open after the socket is closed underneath it" do
    %{socket: socket, state: :open} = :sys.get_state(Process.whereis(Conn))

    # Force an unexpected close: shut the underlying socket and notify the process.
    :gen_tcp.close(socket)
    send(Process.whereis(Conn), {:tcp_closed, socket})

    # It must not sit as a zombie; within the backoff window it reconnects.
    assert eventually(fn -> match?(%{state: :open}, :sys.get_state(Process.whereis(Conn))) end)

    # And it is usable again.
    assert {:ok, _} = RabbitMQStream.Connection.declare_producer(Conn, @stream, "reconnect-ref")
  end

  test "a stray tcp_closed after a deliberate close does not resurrect the connection" do
    conn_pid = Process.whereis(Conn)
    %{socket: socket, state: :open} = :sys.get_state(conn_pid)

    # Deliberate close: client-initiated, goes :open -> :closing -> :closed.
    :ok = Conn.close()

    assert eventually(fn -> match?(%{state: :closed}, :sys.get_state(conn_pid)) end)

    # A stray FIN arriving right after the close handshake (or an
    # auth/vhost-rejection close) must NOT be treated as an unexpected loss.
    send(conn_pid, {:tcp_closed, socket})

    # Wait past the reconnect backoff window (default 1000ms) to give a
    # buggy implementation time to schedule and fire :reconnect.
    Process.sleep(1_500)

    assert %{state: :closed} = :sys.get_state(conn_pid)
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
