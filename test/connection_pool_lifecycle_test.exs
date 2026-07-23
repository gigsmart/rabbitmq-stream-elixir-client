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
  test "re-declaring the same {stream, reference} on one connection currently fails" do
    # delete_stream must run (via the still-open connection) before close(),
    # so both live in the same on_exit callback -- ordering them the other
    # way around would leave delete_stream calling into an already-closed
    # connection and time out.
    on_exit(fn ->
      SupervisedConnection.delete_stream(@stream)
      SupervisedConnection.close()
    end)

    # Throwaway pre-emptive delete: self-heals a stream leaked by a prior
    # failed run so this test is reliably re-runnable instead of failing
    # with a confusing {:error, :stream_already_exists}.
    SupervisedConnection.delete_stream(@stream)
    :ok = SupervisedConnection.create_stream(@stream)

    assert {:ok, _id1} = RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)

    # BUG (pre-fix): the broker rejects the duplicate reference on this connection.
    # Task 7 (idempotent declare) flips this assertion to {:ok, _id2}.
    assert {:error, :precondition_failed} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)
  end
end
