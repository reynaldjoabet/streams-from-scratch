package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import tracing.PullTrace

/**
  * Example 24: The inner handler fails too, so the outer handler gets its error.
  *
  * Two `Handle`s are regrouped just like two `FlatMap`s: see `Reassociate handler`. The outer handler
  * receives the second error, not the first.
  *
  * Run it alone: `sbt 'runMain examples.NestedHandlersTrace'`
  */
object NestedHandlersTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val trace  = PullTrace.console
    val source = Stream.raiseError[Task, String](new RuntimeException("first"))
    val program = source
      .handleErrorWith(_ => Stream.raiseError(new RuntimeException("second")))
      .handleErrorWith(error => Stream(s"recovered from ${error.getMessage}"))
      .toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool) == List("recovered from second"))
