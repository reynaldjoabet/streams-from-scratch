package examples

import java.util.concurrent.ExecutorService

import iomonad.IO
import tracing.PullTrace

/**
  * Example 4: Shows an infinite effectful stream (`repeat`) driven strictly by downstream demand
  * (`take(2)`). Exactly two IO reads execute; the third read never happens.
  *
  * Run it alone: `sbt 'runMain examples.InfiniteReadTrace'`
  */
object InfiniteReadTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import effectful.EffectfulPulls.Stream
    var reads   = 0
    val read    = IO { reads += 1; reads }
    val trace   = PullTrace.console
    val program = Stream.eval(read).repeat.map(_ * 10).take(2).toListWith(trace)
    assert(reads == 0)
    trace.log("Run IO")
    val values = program.unsafeRunSync(pool)
    assert(values == List(10, 20) && reads == 2)
