defmodule RabbitMQStreamTest.ConnectionPoolLifecycle do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule SupervisedConnection do
    use RabbitMQStream.Connection
  end

  setup do
    {:ok, conn} = SupervisedConnection.start_link(host: "localhost", vhost: "/")
    # Unlink so ExUnit force-killing the test process on an assertion failure
    # doesn't take SupervisedConnection down with it -- that's what lets the
    # on_exit/1 cleanup below (which runs afterwards, in its own process)
    # still reach a live connection to delete the stream.
    Process.unlink(conn)
    :ok = SupervisedConnection.connect()
    :ok
  end

  @stream "pool-lifecycle-declare-01"
  @reference "pool-lifecycle-ref-01"

  # A leaked publisher (producer crashed after the broker registered it, before
  # the client recorded the id) is indistinguishable from declaring the SAME
  # {stream, reference} twice on one live connection. This reproduces the prod
  # crash-loop deterministically without simulating a crash.
  #
  # Post-fix (Task 7): the connection now self-heals -- it deletes the stale
  # publisher before re-declaring, so the second declare returns a fresh id
  # instead of {:error, :precondition_failed}. The producer_reference stays
  # stable (dedup continuity); only the connection-local id rotates.
  test "re-declaring the same {stream, reference} self-heals to a fresh publisher" do
    # delete_stream must run (via the still-open connection) before close(),
    # so both live in the same on_exit callback -- ordering them the other
    # way around would leave delete_stream calling into an already-closed
    # connection and time out.
    on_exit(fn ->
      SupervisedConnection.delete_stream(@stream)
      SupervisedConnection.close()
      # SupervisedConnection is registered under a fixed module name shared by
      # every test in this file (it's never re-declared per test), and close/0
      # only transitions the connection's protocol state to :closed -- it does
      # NOT stop the GenServer or free the registered name. Without an explicit
      # stop/0 here, the next test's setup's start_link/1 would deterministically
      # hit {:error, {:already_started, pid}}. GenServer.stop/1 blocks until the
      # process has actually terminated, so the name is guaranteed free before
      # the next test's setup runs.
      SupervisedConnection.stop()
    end)

    # Throwaway pre-emptive delete: self-heals a stream leaked by a prior
    # failed run so this test is reliably re-runnable instead of failing
    # with a confusing {:error, :stream_already_exists}.
    SupervisedConnection.delete_stream(@stream)
    :ok = SupervisedConnection.create_stream(@stream)

    assert {:ok, id1} = RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)

    # Fixed behaviour: the connection reclaims the stale publisher and
    # re-declares, returning a fresh id rather than precondition_failed.
    assert {:ok, id2} = RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)
    assert id2 != id1
  end

  @stream2 "pool-lifecycle-declare-02"
  @reference2 "pool-lifecycle-ref-02"

  test "delete_producer_by_reference/3 removes a registered publisher" do
    on_exit(fn ->
      SupervisedConnection.delete_stream(@stream2)
      SupervisedConnection.close()
      # See the comment in the first test's on_exit: stop/0 is required to
      # free the shared registered name for the next test's setup.
      SupervisedConnection.stop()
    end)

    SupervisedConnection.delete_stream(@stream2)
    :ok = SupervisedConnection.create_stream(@stream2)

    assert {:ok, id1} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream2, @reference2)

    assert :ok =
             RabbitMQStream.Connection.delete_producer_by_reference(SupervisedConnection, @stream2, @reference2)

    assert {:ok, id2} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream2, @reference2)

    assert id2 != id1
  end

  @stream3 "pool-lifecycle-declare-03"
  @reference3 "pool-lifecycle-ref-03"

  test "delete_producer_by_reference/3 on an unregistered {stream, reference} is a no-op" do
    on_exit(fn ->
      SupervisedConnection.delete_stream(@stream3)
      SupervisedConnection.close()
      # See the comment in the first test's on_exit: stop/0 is required to
      # free the shared registered name for the next test's setup.
      SupervisedConnection.stop()
    end)

    SupervisedConnection.delete_stream(@stream3)
    :ok = SupervisedConnection.create_stream(@stream3)

    # Nothing has ever been declared for this {stream, reference} pair on
    # this connection -- deleting it must not crash and must still return :ok.
    assert :ok =
             RabbitMQStream.Connection.delete_producer_by_reference(SupervisedConnection, @stream3, @reference3)
  end

  @stream4 "pool-lifecycle-declare-04"
  @reference4 "pool-lifecycle-ref-04"

  test "declaring the same {stream, reference} repeatedly self-heals every time (no accumulation)" do
    on_exit(fn ->
      SupervisedConnection.delete_stream(@stream4)
      SupervisedConnection.close()
      # See the comment in the first test's on_exit: stop/0 is required to
      # free the shared registered name for the next test's setup.
      SupervisedConnection.stop()
    end)

    SupervisedConnection.delete_stream(@stream4)
    :ok = SupervisedConnection.create_stream(@stream4)

    assert {:ok, id1} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream4, @reference4)

    assert {:ok, id2} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream4, @reference4)

    assert {:ok, id3} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream4, @reference4)

    # Reference is stable across repeated re-declares; the connection-local id
    # rotates each time -- no precondition_failed, no id accumulation.
    assert id1 != id2
    assert id2 != id3
    assert id1 != id3
  end

  @c_stream "pool-lifecycle-subscribe-01"

  # Probe: does the consumer subscribe path have the same producer-style leak
  # (Task 7)? Producers leak because the broker rejects a duplicate publisher
  # for the same {stream, reference} on one connection with precondition_failed.
  # Subscribe has no client-supplied reference -- the connection assigns an
  # auto-incrementing subscriber_sequence id per call, so two subscribes to the
  # SAME stream on the same connection should get DIFFERENT subscription ids
  # and both succeed, with no broker-side rejection. This test proves (or
  # disproves) that hypothesis instead of assuming it.
  test "a consumer that dies without unsubscribe can be replaced without wedging" do
    on_exit(fn ->
      SupervisedConnection.delete_stream(@c_stream)
      SupervisedConnection.close()
      # See the comment in the first test's on_exit: stop/0 is required to
      # free the shared registered name for the next test's setup.
      SupervisedConnection.stop()
    end)

    # Throwaway pre-emptive delete: self-heals a stream leaked by a prior
    # failed run so this test is reliably re-runnable.
    SupervisedConnection.delete_stream(@c_stream)
    :ok = SupervisedConnection.create_stream(@c_stream)

    task = fn ->
      RabbitMQStream.Connection.subscribe(SupervisedConnection, @c_stream, self(), :next, 50_000, [])
    end

    assert {:ok, sub1} = task.()
    # Simulate a dead subscriber that never unsubscribed, then a fresh one:
    assert {:ok, sub2} = task.()
    assert sub2 != sub1
  end
end
