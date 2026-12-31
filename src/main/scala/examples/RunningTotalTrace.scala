package examples

import tracing.PullTrace

/**
  * Example 17: `mapAccumulate` carries a state from one element to the next.
  *
  * The state is not a variable: it is an argument of the continuation that waits for the next element.
  * `count` and `tally` work in the same way.
  *
  * Run it alone: `sbt 'runMain examples.RunningTotalTrace'`
  */
object RunningTotalTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val totals = Stream(5, 10, 20)
      .toPull
      .mapAccumulate(0)((total, n) => (total + n, total + n))
      .map(_ => ())
      .toStream
    assert(totals.toListWith(PullTrace.console) == List(5, 15, 35))
