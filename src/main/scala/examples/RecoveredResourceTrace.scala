package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import tracing.PullTrace

/**
  * Example 31: Work on an open resource fails, and a handler takes over.
  *
  * A handler does not close anything by itself. In the first part the resource stays open during the
  * recovery and is closed at the end of the run. In the second part `.scope` closes it before the
  * handler starts.
  *
  * Run it alone: `sbt 'runMain examples.RecoveredResourceTrace'`
  */
object RecoveredResourceTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    import resources.Resources.Stream
    def recovery(exampleResources: ExampleResources): Stream[Task, String] =
      Stream.eval(Task { exampleResources.record("recover"); "backup" })
    def failingWork(exampleResources: ExampleResources): Stream[Task, String] =
      exampleResources
        .open("file")
        .mapEval(_ => Task.raiseError[String](new RuntimeException("bad data")))

    println("Without scope: closed at the end")
    val program = failingWork(exampleResources)
      .handleErrorWith(_ => recovery(exampleResources))
      .toListWith(trace)
    assert(program.unsafeRunSync(pool) == List("backup"))
    assert(exampleResources.events == List("open file", "recover", "close file"))

    println("\nWith scope: closed before the recovery")
    val scopedResources = ExampleResources(trace)
    val scopedProgram = failingWork(scopedResources)
      .scope
      .handleErrorWith(_ => recovery(scopedResources))
      .toListWith(trace)
    assert(scopedProgram.unsafeRunSync(pool) == List("backup"))
    assert(scopedResources.events == List("open file", "close file", "recover"))
