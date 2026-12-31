package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.PullTrace

/**
  * Example 35: A handler only catches the errors of the part before it.
  *
  * Both parts have the same source, the same failing step and the same handler. Only the position of
  * the handler differs. In the first part the `Handle` is inside the `Uncons`, around the source. The
  * failing step runs after that, outside it.
  *
  * Run it alone: `sbt 'runMain examples.HandlerPositionTrace'`
  */
object HandlerPositionTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val trace   = PullTrace.console
    val failure = new RuntimeException("cannot save")

    val source: Stream[Task, Int]      = Stream(1)
    def failingSave(n: Int): Task[Int] = Task.raiseError(failure)

    println("Handler before the failing step: not caught")
    val handledTooEarly =
      source.handleErrorWith(_ => Stream(-1)).mapEval(failingSave).toListWith(trace)
    assert(handledTooEarly.unsafeAttemptRunSync(pool) == Failure(failure))

    println("\nHandler after the failing step: caught")
    val handledAfter =
      source.mapEval(failingSave).handleErrorWith(_ => Stream(-1)).toListWith(trace)
    assert(handledAfter.unsafeRunSync(pool) == List(-1))
