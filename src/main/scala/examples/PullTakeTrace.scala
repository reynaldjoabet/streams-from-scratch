package examples

import iomonad.Monad
import tracing.PullTrace

/**
  * Example 33: The result of `take` on a pull tells why it stopped.
  *
  * `None` means that `take` reached its limit, and `Some(result)` that the source ended first. Taking
  * exactly as many as there are gives `None`: `take` stops without asking whether there is more.
  * `Stream.take` throws this result away.
  *
  * Run it alone: `sbt 'runMain examples.PullTakeTrace'`
  */
object PullTakeTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Pull
    given Monad[scala.util.control.TailCalls.TailRec] = Monad.tailrecMonad
    val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")

    println("take(2): the limit is reached")
    val limited = numbers.take(2).foldWith(PullTrace.console)(List.empty[Int])(_ :+ _).result
    assert(limited == (None, List(2, 4)))

    println("\ntake(3): the source ends first")
    val ended = numbers.take(3).foldWith(PullTrace.console)(List.empty[Int])(_ :+ _).result
    assert(ended == (Some("done"), List(2, 4)))
