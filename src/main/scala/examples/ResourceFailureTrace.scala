package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.PullTrace

/**
  * Example 6b: Shows a resource closed after a failure. An effect fails after acquisition, and scope
  * teardown still runs `close` before propagating the original exception.
  *
  * Run it alone: `sbt 'runMain examples.ResourceFailureTrace'`
  */
object ResourceFailureTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import resources.Resources.Stream

    val events  = scala.collection.mutable.ListBuffer.empty[String]
    val trace   = PullTrace.console
    val boom    = new RuntimeException("bad sensor reading")
    def acquire = Task {
      events += "open"
      trace.log("Resource event: open")
      7
    }
    def release(n: Int) = Task {
      events += "close"
      trace.log("Resource event: close")
    }
    val failing =
      Stream.resource(acquire)(release).mapEval(_ => Task.raiseError[Int](boom))
    val program = failing.toListWith(trace)
    assert(events.isEmpty)
    trace.log("Run Task")
    val result = program.unsafeAttemptRunSync(pool)
    assert(result == Failure(boom) && events.toList == List("open", "close"))
