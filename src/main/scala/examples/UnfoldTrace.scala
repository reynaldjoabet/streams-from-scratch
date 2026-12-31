package examples

import tracing.PullTrace

/**
  * Example 19: `unfold` builds a stream from a state, one element at a time.
  *
  * The state counts down from 3. The function is called again only when the next element is asked for,
  * and `None` ends the stream.
  *
  * Run it alone: `sbt 'runMain examples.UnfoldTrace'`
  */
object UnfoldTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    val trace     = PullTrace.console
    val countdown = Stream.unfold(3) { n =>
      trace.log(s"unfold called with $n")
      if n > 0 then Some((n, n - 1)) else None
    }
    assert(countdown.toListWith(trace) == List(3, 2, 1))
