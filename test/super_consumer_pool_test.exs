defmodule RabbitMQStreamTest.SuperConsumerPool do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule Conn do
    use RabbitMQStream.Connection
  end

  defmodule RecordingPool do
    @behaviour RabbitMQStream.ConnectionPool
    def start, do: Agent.start_link(fn -> [] end, name: __MODULE__)
    def keys, do: Agent.get(__MODULE__, &Enum.reverse(&1))
    @impl true
    def checkout_connection({:recording, server}, key) do
      Agent.update(__MODULE__, &[key | &1])
      {:ok, server}
    end

    @impl true
    def checkin_connection(_ref, _conn), do: :ok
  end

  defmodule PooledConsumer do
    use RabbitMQStream.SuperConsumer,
      super_stream: "pool-sc-test",
      partitions: 3,
      initial_offset: :next,
      connection:
        {RabbitMQStreamTest.SuperConsumerPool.RecordingPool, {:recording, RabbitMQStreamTest.SuperConsumerPool.Conn}}

    @impl true
    def handle_message(_msg, _state), do: :ok
    @impl true
    def handle_update(_state, _active), do: {:ok, :next}
  end

  setup do
    {:ok, conn} = Conn.start_link(host: "localhost", vhost: "/")
    # Unlink so ExUnit force-killing the test process on an assertion failure
    # doesn't take Conn down with it -- that's what lets the on_exit/1 cleanup
    # below (which runs afterwards, in its own process) still reach a live
    # connection to delete the super stream.
    Process.unlink(conn)
    :ok = Conn.connect()
    {:ok, _} = RecordingPool.start()

    # Throwaway pre-emptive delete: self-heals a super stream (and its
    # partition streams, which create_super_stream provisions itself below --
    # do NOT create them separately first, that races/collides with it) leaked
    # by a prior failed run so this test is reliably re-runnable.
    Conn.delete_super_stream("pool-sc-test")

    :ok = Conn.create_super_stream("pool-sc-test", for(i <- 0..2, do: {"#{i}", "pool-sc-test-#{i}"}), [])

    on_exit(fn -> Conn.delete_super_stream("pool-sc-test") end)

    :ok
  end

  test "each consumer partition checks out a connection keyed by its partition name" do
    assert {:ok, _} = PooledConsumer.start_link([])
    Process.sleep(500)
    keys = RecordingPool.keys()
    assert "pool-sc-test-0" in keys
    assert "pool-sc-test-1" in keys
    assert "pool-sc-test-2" in keys
  end
end
