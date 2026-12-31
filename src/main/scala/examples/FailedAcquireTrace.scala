package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 29: The second resource can't be opened.
  *
  * It is not released, because it never existed. The first one was open, so it is closed.
  *
  * Run it alone: `sbt 'runMain examples.FailedAcquireTrace'`
  */
object FailedAcquireTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    import resources.Resources.Stream
    val failure = new RuntimeException("no permission")
    val program = exampleResources
      .open("directory")
      .flatMap(LabelledFunction.named("open the file") { _ =>
        Stream.resource(Task.raiseError[String](failure))(_ => Task(exampleResources.record("close file")))
      })
      .toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeAttemptRunSync(pool) == Failure(failure))
    assert(exampleResources.events == List("open directory", "close directory"))
