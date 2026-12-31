package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.PullTrace

/**
  * Example 23: Nobody handles the error, so the whole run fails.
  *
  * The 1 was emitted and added to the list, but the caller gets only the failure. Compare the end of
  * the trace with example 5.
  *
  * Run it alone: `sbt 'runMain examples.UnhandledErrorTrace'`
  */
object UnhandledErrorTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val failure = new IllegalStateException("source is gone")
    val trace   = PullTrace.console
    val program = (Stream(1) ++ Stream.raiseError[Task, Int](failure)).toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeAttemptRunSync(pool) == Failure(failure))
