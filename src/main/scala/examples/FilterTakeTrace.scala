package examples

import tracing.PullTrace

/**
  * Example 2: Shows pull-based demand in action.
  *
  * `Stream(1, 2, 3, 4, 5, 6).filter(_ % 2 == 0).take(2)` pulls 1 (rejected), 2 (emitted, budget 2
  * -> 1), 3 (rejected), 4 (emitted, budget 1 -> 0). Once budget reaches 0, `take(0)` immediately
  * returns `Result(None)` — notice in the trace that 5 and 6 are NEVER stepped!
  *
  * Run it alone: `sbt 'runMain examples.FilterTakeTrace'`
  */
object FilterTakeTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val pipeline = Stream(1, 2, 3, 4, 5, 6).filter(_ % 2 == 0).take(2)
    val observed = pipeline.toListWith(PullTrace.console)
    assert(observed == List(2, 4) && observed == pipeline.toList)
