defmodule RabbitMQStream.SuperConsumer.Manager do
  @moduledoc false
  alias RabbitMQStream.SuperConsumer
  alias RabbitMQStream.SuperStream.Helpers
  alias RabbitMQStream.ConnectionPool.Resolver

  use GenServer

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: opts[:name])
  end

  @impl true
  def init(opts \\ []) do
    state = struct(SuperConsumer, opts)

    {:ok, state, {:continue, :start}}
  end

  @impl true
  def handle_continue(:start, %SuperConsumer{} = state) do
    {pool_mod, pool_ref} = Resolver.resolve(state.connection)

    {:ok, meta_conn} = pool_mod.checkout_connection(pool_ref, state.super_stream)
    partitions = Helpers.get_partitions(meta_conn, state.super_stream, state.partitions)

    for partition <- partitions do
      {:ok, conn} = pool_mod.checkout_connection(pool_ref, partition)

      {:ok, _pid} =
        DynamicSupervisor.start_child(
          state.dynamic_supervisor,
          {
            RabbitMQStream.Consumer,
            Keyword.merge(state.consumer_opts,
              name: {:via, Registry, {state.registry, partition}},
              stream_name: partition,
              connection: conn,
              consumer_module: state.consumer_module,
              properties: [
                single_active_consumer: true,
                super_stream: state.super_stream
              ]
            )
          }
        )
    end

    # Unlike SuperProducer.Manager, we do NOT persist the resolved
    # {pool_mod, pool_ref} back into state.connection: the consumer Manager has
    # no post-init route/re-checkout path (no publish handler that resolves
    # partitions on the fly), so the resolved pool is never needed again after
    # this handle_continue completes.
    {:noreply, state, :hibernate}
  end
end
