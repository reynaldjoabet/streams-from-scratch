package examples

import java.util.concurrent.ExecutorService

import scala.util.Failure

import iomonad.Task
import tracing.PullTrace

/**
  * Example 36: The work fails, and then closing the resource fails too.
  *
  * The caller gets only the error of the close. The first error, usually the cause of the trouble, is
  * in the trace but not in the result. This is a limit of this small interpreter.
  *
  * Run it alone: `sbt 'runMain examples.FailedWorkAndReleaseTrace'`
  */
object FailedWorkAndReleaseTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import resources.Resources.Stream
    val trace          = PullTrace.console
    val workFailure    = new RuntimeException("bad data")
    val releaseFailure = new RuntimeException("disk full")
    val program = Stream
      .resource(Task.now("file"))(_ => Task.raiseError[Unit](releaseFailure))
      .mapEval(_ => Task.raiseError[String](workFailure))
      .toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeAttemptRunSync(pool) == Failure(releaseFailure))
