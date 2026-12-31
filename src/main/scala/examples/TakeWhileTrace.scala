package examples

import iomonad.Monad
import tracing.PullTrace

/**
  * Example 15: `takeWhile` emits elements until one fails the test, and returns the rest.
  *
  * The element that failed (3) is not lost. It is put back in front of the remaining pull, which is the
  * final result.
  *
  * Run it alone: `sbt 'runMain examples.TakeWhileTrace'`
  */
object TakeWhileTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Stream
    given Monad[scala.util.control.TailCalls.TailRec] = Monad.tailrecMonad
    val (remainder, taken) = Stream(1, 2, 3, 4)
      .toPull
      .takeWhile(_ < 3)
      .foldWith(PullTrace.console)(List.empty[Int])(_ :+ _)
      .result
    assert(taken == List(1, 2))
    assert(remainder.toStream.toList == List(3, 4))
