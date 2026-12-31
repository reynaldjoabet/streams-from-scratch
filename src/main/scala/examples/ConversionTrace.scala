package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import resources.ResourcesExample
import tracing.PullTrace

/**
  * Example 8: Runs the Fahrenheit to Celsius pipe without any files.
  *
  * The comment and the word that isn't a number are dropped at different stages. Find the two places
  * in the trace. Then follow `" 212 "` until it comes out as `"100.0"`.
  *
  * Run it alone: `sbt 'runMain examples.ConversionTrace'`
  */
object ConversionTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import resources.Resources.Stream
    val readings: Stream[Task, String] = Stream("# readings", "oops", " 212 ")
    val trace   = PullTrace.console
    val program = ResourcesExample.conversion(readings).toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool) == List("100.0"))
