defmodule RabbitMQStream.Producer.LifeCycle do
  @moduledoc false
  use GenServer

  # Callbacks
  @impl GenServer
  def init(opts \\ []) do
    reference_name = Keyword.get(opts, :reference_name, Atom.to_string(opts[:producer_module]))
    connection = Keyword.get(opts, :connection) || raise(":connection is required")
    stream_name = Keyword.get(opts, :stream_name) || raise(":stream_name is required")

    state = %RabbitMQStream.Producer{
      id: nil,
      sequence: nil,
      stream_name: stream_name,
      connection: connection,
      reference_name: reference_name,
      producer_module: opts[:producer_module]
    }

    {:ok, state, {:continue, opts}}
  end

  @impl GenServer
  def handle_continue(opts, state) do
    state =
      if state.producer_module != nil and function_exported?(state.producer_module, :before_start, 2) do
        apply(state.producer_module, :before_start, [opts, state])
      else
        state
      end

    with {:ok, state} <- declare_and_refresh(state) do
      :ok = RabbitMQStream.Connection.subscribe_reconnect(state.connection, self())
      {:noreply, state}
    else
      err ->
        {:stop, err, state}
    end
  end

  @impl GenServer
  def handle_cast({:publish, {message, filter_value}}, %RabbitMQStream.Producer{} = state) when is_binary(message) do
    :ok = RabbitMQStream.Connection.publish(state.connection, state.id, state.sequence, message, filter_value)

    {:noreply, %{state | sequence: state.sequence + 1}}
  end

  # After a socket loss the connection drops every producer/subscription
  # registration it held; the broker no longer knows about this producer's
  # `id` at all. Re-declaring (idempotent by `reference_name`) and refreshing
  # the sequence puts the producer back in the same state as a first start,
  # without disturbing anything already in-flight in the mailbox.
  @impl GenServer
  def handle_info({:rabbitmq_stream, :reconnected}, %RabbitMQStream.Producer{} = state) do
    with {:ok, state} <- declare_and_refresh(state) do
      {:noreply, state}
    else
      err ->
        {:stop, err, state}
    end
  end

  defp declare_and_refresh(%RabbitMQStream.Producer{} = state) do
    with {:ok, id} <-
           RabbitMQStream.Connection.declare_producer(state.connection, state.stream_name, state.reference_name),
         {:ok, sequence} <-
           RabbitMQStream.Connection.query_producer_sequence(state.connection, state.stream_name, state.reference_name) do
      {:ok, %{state | id: id, sequence: sequence + 1}}
    end
  end

  @impl GenServer
  def terminate(_reason, %{id: nil} = state) do
    # We never learned our connection-local id (e.g. the declare call timed out),
    # but the connection tracks it by reference, so ask it to clean up the leak.
    safe_cleanup(fn ->
      RabbitMQStream.Connection.delete_producer_by_reference(
        state.connection,
        state.stream_name,
        state.reference_name
      )
    end)

    :ok
  end

  def terminate(_reason, state) do
    safe_cleanup(fn -> RabbitMQStream.Connection.delete_producer(state.connection, state.id) end)
    :ok
  end

  # During app-wide shutdown the connection process may already be down by
  # the time a producer's terminate/2 runs its cleanup GenServer.call. Treat
  # that as nothing to clean up rather than letting the exit propagate out of
  # terminate/2.
  defp safe_cleanup(fun) do
    fun.()
  catch
    :exit, _ -> :ok
  end
end
