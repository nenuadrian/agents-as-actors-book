defmodule Session do
  use GenServer

  def start_link(task_id), do: GenServer.start_link(__MODULE__, task_id)
  def steer(pid, text), do: GenServer.cast(pid, {:steer, text})
  def transcript(pid), do: GenServer.call(pid, :transcript, 5_000)

  @impl true
  def init(task_id), do: {:ok, %{task: task_id, transcript: []}}

  @impl true
  def handle_cast({:steer, text}, state) do
    {:noreply, %{state | transcript: state.transcript ++ ["user: " <> text]}}
  end

  @impl true
  def handle_call(:transcript, _from, state) do
    {:reply, state.transcript, state}
  end
end

{:ok, pid} = Session.start_link("task-8")
Session.steer(pid, "fix the missing null check in auth.py")
Session.transcript(pid)  # ["user: fix the missing null check in auth.py"]
