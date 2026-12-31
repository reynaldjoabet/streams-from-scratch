package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 37: A resource is used for two values, and then the work fails.
  *
  * Without a handler the run fails and the collected list is lost, but the two saves have happened.
  * With a handler the two values are kept and the recovery is added. The resource is closed once in
  * both parts, at the end.
  *
  * Run it alone: `sbt 'runMain examples.LateFailureTrace'`
  */
object LateFailureTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import resources.Resources.Stream
    val trace   = PullTrace.console
    val failure = new RuntimeException("connection lost")

    def savedNumbers(exampleResources: ExampleResources): Stream[Task, Int] =
      def save(n: Int): Stream[Task, Int] =
        Stream.eval(Task { exampleResources.record(s"save $n"); n })
      exampleResources
        .open("file")
        .flatMap(LabelledFunction.named("save two, then fail") { _ =>
          save(1) ++ save(2) ++ Stream.raiseError(failure)
        })

    def recovery(exampleResources: ExampleResources): Stream[Task, Int] =
      Stream.eval(Task { exampleResources.record("recover"); -1 })

    println("Without a handler: the list is lost")
    val unhandledResources = ExampleResources(trace)
    val unhandled          = savedNumbers(unhandledResources).toListWith(trace)
    assert(unhandled.unsafeAttemptRunSync(pool) == Failure(failure))
    assert(unhandledResources.events == List("open file", "save 1", "save 2", "close file"))

    println("\nWith a handler: both values are kept")
    val handledResources = ExampleResources(trace)
    val handled = savedNumbers(handledResources)
      .handleErrorWith(_ => recovery(handledResources))
      .toListWith(trace)
    assert(handled.unsafeRunSync(pool) == List(1, 2, -1))
    assert(handledResources.events ==
      List("open file", "save 1", "save 2", "recover", "close file"))
