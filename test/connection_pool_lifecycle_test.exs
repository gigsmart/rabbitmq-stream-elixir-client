defmodule RabbitMQStreamTest.ConnectionPoolLifecycle do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule SupervisedConnection do
    use RabbitMQStream.Connection
  end

  setup do
    {:ok, _conn} = SupervisedConnection.start_link(host: "localhost", vhost: "/")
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
    :ok = SupervisedConnection.create_stream(@stream)

    assert {:ok, _id1} = RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)

    # BUG (pre-fix): the broker rejects the duplicate reference on this connection.
    # Task 7 (idempotent declare) flips this assertion to {:ok, _id2}.
    assert {:error, :precondition_failed} =
             RabbitMQStream.Connection.declare_producer(SupervisedConnection, @stream, @reference)

    # NOTE: cleanup is inline (not via on_exit/1) to match this suite's existing
    # convention (see producer_test.exs). ExUnit force-kills the test process
    # after the test body returns; SupervisedConnection is start_link-linked to
    # that process (not trap_exit), so it is already dead by the time an
    # on_exit callback would run in its own, later process -- confirmed
    # reproducible with a bare `Agent.start_link` too, independent of this lib.
    SupervisedConnection.delete_stream(@stream)
  end
end
