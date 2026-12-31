package examples

import iomonad.Task
import resources.Resources.Stream
import tracing.PullTrace

/** Resources that record in `events`, and in the trace, when they are opened and closed. */
final class ExampleResources(trace: PullTrace):

  private var recorded = List.empty[String]

  def events: List[String] = recorded

  def record(event: String): Unit =
    recorded = recorded :+ event
    trace.log(s"Event: $event")

  /** A resource that emits its own name while it is open. */
  def open(name: String): Stream[Task, String] =
    Stream.resource(Task { record(s"open $name"); name })(_ => Task(record(s"close $name")))
