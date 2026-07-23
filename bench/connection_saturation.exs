# Run: mix run bench/connection_saturation.exs
# Drives N concurrent declare+publish workers through ONE connection and reports
# how many calls exceed the client's 5s GenServer.call timeout. This is the
# saturation that triggered the prod leak. Plan B re-runs the equivalent against
# a 4-connection pool to show the timeouts disappear.

defmodule Bench.ConnectionSaturation do
  defmodule Conn do
    use RabbitMQStream.Connection
  end

  @stream_prefix "sat-bench"
  @partitions 8
  @workers 200

  def run do
    {:ok, _} = Conn.start_link(host: "localhost", vhost: "/")
    :ok = Conn.connect()

    for i <- 0..(@partitions - 1), do: Conn.create_stream("#{@stream_prefix}-#{i}")

    parent = self()

    timeouts =
      1..@workers
      |> Enum.map(fn n ->
        spawn_monitor(fn ->
          stream = "#{@stream_prefix}-#{rem(n, @partitions)}"

          result =
            try do
              RabbitMQStream.Connection.declare_producer(Conn, stream, "ref-#{n}")
            catch
              :exit, {:timeout, _} -> :timeout
            end

          send(parent, {:done, result})
        end)
      end)
      |> length()
      |> then(fn _ -> collect(@workers, 0) end)

    IO.puts("workers=#{@workers} partitions=#{@partitions} timeouts=#{timeouts}")
    for i <- 0..(@partitions - 1), do: Conn.delete_stream("#{@stream_prefix}-#{i}")
  end

  defp collect(0, acc), do: acc

  defp collect(remaining, acc) do
    receive do
      {:done, :timeout} -> collect(remaining - 1, acc + 1)
      {:done, _} -> collect(remaining - 1, acc)
    after
      30_000 -> acc
    end
  end
end

Bench.ConnectionSaturation.run()
