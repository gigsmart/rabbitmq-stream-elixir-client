defmodule RabbitMQStreamTest.ConnectionReconnect do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule Conn do
    use RabbitMQStream.Connection
  end

  defmodule Unreachable do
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

  test "keeps retrying when the broker is unreachable at retry time (no zombie)" do
    # Short backoff so several retry windows elapse inside the test.
    prev = Application.get_env(:rabbitmq_stream, :reconnect_backoff_ms)
    Application.put_env(:rabbitmq_stream, :reconnect_backoff_ms, 50)

    # Point at a port with no listener. localhost:5599 is verified free in the
    # environment setup; every connect attempt will fail at the TCP layer.
    {:ok, pid} = Unreachable.start_link(host: "localhost", port: 5599, lazy: true)

    on_exit(fn ->
      # Restore exactly: when unset before, DELETE it -- putting nil back makes
      # get_env return nil instead of the 1_000 default and poisons other tests.
      if prev == nil do
        Application.delete_env(:rabbitmq_stream, :reconnect_backoff_ms)
      else
        Application.put_env(:rabbitmq_stream, :reconnect_backoff_ms, prev)
      end

      try do
        Unreachable.stop()
      catch
        _, _ -> :ok
      end
    end)

    # A lazy connection sits in :closed. Kick the reconnect FSM once: this runs
    # handle_info(:reconnect, %{state: :closed}) -> handle_continue({:connect}),
    # which is the exact "broker unreachable at retry time" path. Each failed
    # attempt logs one "Failed to connect ..." line.
    log =
      capture_log(fn ->
        send(pid, :reconnect)
        # ~6 backoff windows: proves it keeps attempting, not that it fired once.
        Process.sleep(350)
      end)

    attempts =
      log
      |> String.split("Failed to connect to localhost:5599")
      |> length()
      |> Kernel.-(1)

    # MORE THAN ONE attempt => it rescheduled after the first failure instead of
    # giving up. (Deterministic on the reschedule; we assert "keeps attempting",
    # not "recovers when the broker returns" -- the latter can't be staged in
    # this suite without a controllable listener on 5599.)
    assert attempts > 1,
           "expected the connection to keep retrying (>1 attempt), got #{attempts}"

    # It stays alive and parked in :closed between attempts -- a live retrying
    # FSM, never a crashed process nor a resurrected/open one.
    assert Process.alive?(pid)
    assert %{state: :closed} = :sys.get_state(pid)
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
