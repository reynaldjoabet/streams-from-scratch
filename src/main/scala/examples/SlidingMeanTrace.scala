package examples

import tracing.PullTrace

/**
  * Example 18: `slidingMean` averages the last two elements.
  *
  * It remembers only those two, so it works on an infinite source.
  *
  * Run it alone: `sbt 'runMain examples.SlidingMeanTrace'`
  */
object SlidingMeanTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val means = Stream.iterate(10)(_ + 10).toPull.slidingMean(2).toStream.take(3)
    assert(means.toListWith(PullTrace.console) == List(10.0, 15.0, 25.0))
