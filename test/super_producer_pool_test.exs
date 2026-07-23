defmodule RabbitMQStreamTest.SuperProducerPool do
  use ExUnit.Case, async: false

  @moduletag :v3_11
  @moduletag :v3_12
  @moduletag :v3_13

  defmodule Conn do
    use RabbitMQStream.Connection
  end

  # Records which key each partition checked out; hands back the one real conn.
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

  defmodule PooledProducer do
    use RabbitMQStream.SuperProducer,
      super_stream: "pool-sp-test",
      partitions: 3,
      connection:
        {RabbitMQStreamTest.SuperProducerPool.RecordingPool, {:recording, RabbitMQStreamTest.SuperProducerPool.Conn}}

    @impl true
    def routing_key(msg, partitions), do: msg |> :erlang.phash2(partitions) |> Integer.to_string()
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
    Conn.delete_super_stream("pool-sp-test")

    :ok = Conn.create_super_stream("pool-sp-test", for(i <- 0..2, do: {"#{i}", "pool-sp-test-#{i}"}), [])

    on_exit(fn -> Conn.delete_super_stream("pool-sp-test") end)

    :ok
  end

  test "each partition checks out a connection keyed by its partition name" do
    assert {:ok, _} = PooledProducer.start_link([])
    Process.sleep(500)
    keys = RecordingPool.keys()
    # one checkout per partition stream (plus the manager's metadata checkout)
    assert "pool-sp-test-0" in keys
    assert "pool-sp-test-1" in keys
    assert "pool-sp-test-2" in keys
  end
end
