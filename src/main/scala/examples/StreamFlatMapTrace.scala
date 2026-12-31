package examples

import tracing.PullTrace

/**
  * Example 14: `flatMap` on a stream replaces each element with a stream of its own.
  *
  * The inner stream of 1 is finished completely before 2 is asked for.
  *
  * Run it alone: `sbt 'runMain examples.StreamFlatMapTrace'`
  */
object StreamFlatMapTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val repeated = Stream(1, 2).flatMap(n => Stream(n, n * 10))
    assert(repeated.toListWith(PullTrace.console) == List(1, 10, 2, 20))
