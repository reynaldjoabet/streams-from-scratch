package examples

import monoids.Monoid
import tracing.PullTrace

/**
  * Example 32: `count` and `tally` emit a starting value before they ask for any input.
  *
  * Look for `0` in the accumulator before the first `Uncons` step. Both therefore emit one value more
  * than the source, and an empty source still gives one value.
  *
  * Run it alone: `sbt 'runMain examples.CountTallyTrace'`
  */
object CountTallyTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val numbers = Stream(5, 10)

    println("count: how many so far")
    val counts = numbers.toPull.count.toStream
    assert(counts.toListWith(PullTrace.console) == List(0, 1, 2))

    println("\ntally: the sum so far")
    val sums = numbers.toPull.tally(using Monoid.intAddition).toStream
    assert(sums.toListWith(PullTrace.console) == List(0, 5, 15))
