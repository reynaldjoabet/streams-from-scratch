package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 30: Closing the inner resource fails.
  *
  * The outer one is still closed, and only then does the caller get the error.
  *
  * Run it alone: `sbt 'runMain examples.FailedReleaseTrace'`
  */
object FailedReleaseTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    import resources.Resources.Stream
    val failure = new RuntimeException("disk full")
    val program = exampleResources
      .open("directory")
      .flatMap(LabelledFunction.named("open the file") { _ =>
        Stream.resource(Task.now("file"))(_ => Task.raiseError[Unit](failure))
      })
      .toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeAttemptRunSync(pool) == Failure(failure))
    assert(exampleResources.events == List("open directory", "close directory"))
