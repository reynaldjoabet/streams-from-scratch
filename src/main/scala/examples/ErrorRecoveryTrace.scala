package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import tracing.PullTrace

/**
  * Example 5: Shows how `Handle` emits `1`, keeps the handler wrapped around the remaining tail
  * (`Handle(tl, <_ => Stream.eval(Task.now(-1))>)`), catches the failure on the next step, and switches cleanly to the
  * recovery stream (`-1`).
  *
  * Run it alone: `sbt 'runMain examples.ErrorRecoveryTrace'`
  */
object ErrorRecoveryTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val failure   = new IllegalArgumentException("invalid reading")
    val source    = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](failure)
    val recovered = source.handleErrorWith(_ => Stream.eval(Task.now(-1)))
    val trace     = PullTrace.console
    val program   = recovered.toListWith(trace)
    trace.log("Run Task")
    val values = program.unsafeRunSync(pool)
    assert(values == List(1, -1))
