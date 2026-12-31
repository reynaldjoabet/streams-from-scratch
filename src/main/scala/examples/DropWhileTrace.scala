package examples

import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 16: `dropWhile` skips elements until one fails the test.
  *
  * It emits nothing itself. Its result is the remaining pull, and the `flatMap` after it starts to run
  * that. The test is never applied again, so the last 1 is kept.
  *
  * Run it alone: `sbt 'runMain examples.DropWhileTrace'`
  */
object DropWhileTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val kept = Stream(1, 2, 3, 1)
      .toPull
      .dropWhile(_ < 3)
      .flatMap(LabelledFunction.named("run the remainder")(remainder => remainder))
      .toStream
    assert(kept.toListWith(PullTrace.console) == List(3, 1))
