package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 6a: Shows a resource closed by an early stop. `scope#2` stays open while `10` is emitted,
  * `20` is never pulled, and `take(1)`'s scope closes `scope#2` (running `close`) immediately.
  *
  * Run it alone: `sbt 'runMain examples.ResourceEarlyStopTrace'`
  */
object ResourceEarlyStopTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import resources.Resources.Stream

    val events  = scala.collection.mutable.ListBuffer.empty[String]
    val trace   = PullTrace.console
    def acquire = Task {
      events += "open"
      trace.log("Resource event: open")
      List(10, 20)
    }
    def release(xs: List[Int]) = Task {
      events += "close"
      trace.log("Resource event: close")
    }
    val pipeline =
      Stream
        .resource(acquire)(release)
        // `labelled` makes the trace show this function's code instead of `<continue>`.
        .flatMap(LabelledFunction.labelled(xs => Stream.fromList(xs)))
        .take(1)
    val program = pipeline.toListWith(trace)
    assert(events.isEmpty)
    trace.log("Run Task")
    val values = program.unsafeRunSync(pool)
    assert(values == List(10) && events.toList == List("open", "close"))
