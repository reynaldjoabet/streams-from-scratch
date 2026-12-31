package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.PullTrace

/**
  * Example 25: `onComplete` runs after success and after failure, but not after an early stop.
  *
  * In the third part `take(1)` never asks for more, so nothing reaches the cleanup. That is why stage 4
  * has scopes.
  *
  * Run it alone: `sbt 'runMain examples.OnCompleteTrace'`
  */
object OnCompleteTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    var cleanups = 0
    val trace    = PullTrace.console
    val cleanup  = Stream.eval(Task { cleanups += 1; trace.log("Event: cleanup") }).drain
    val failure  = new RuntimeException("read failed")

    println("After success")
    val success = Stream(1).onComplete(cleanup).toListWith(trace)
    assert(success.unsafeRunSync(pool) == List(1) && cleanups == 1)

    println("\nAfter failure")
    val failed = Stream.raiseError[Task, Int](failure).onComplete(cleanup).toListWith(trace)
    assert(failed.unsafeAttemptRunSync(pool) == Failure(failure) && cleanups == 2)

    println("\nAfter an early stop: no cleanup")
    val stopped = Stream(1, 2).onComplete(cleanup).take(1).toListWith(trace)
    assert(stopped.unsafeRunSync(pool) == List(1) && cleanups == 2)
