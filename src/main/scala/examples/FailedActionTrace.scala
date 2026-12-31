package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import tracing.PullTrace

/**
  * Example 22: An effect throws an exception, and a handler replaces the rest of the stream.
  *
  * In example 5 the stream itself raises the error. Here it comes from the effect, and the handler
  * catches it in the same way. The element after the failure is never read.
  *
  * Run it alone: `sbt 'runMain examples.FailedActionTrace'`
  */
object FailedActionTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val trace  = PullTrace.console
    val source = Stream(" 1 ", "two", "3").mapEval(text => Task(text.trim.toInt))
    val program = source.handleErrorWith(_ => Stream(-1)).toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool) == List(1, -1))
