package examples

import iomonad.Monad
import tracing.PullTrace

/**
  * Example 13: `map` changes the final result, `mapOutput` changes each output.
  *
  * `map` waits as one continuation until the end. `mapOutput` must look at every output, so its trace
  * has an `Uncons` for each one.
  *
  * Run it alone: `sbt 'runMain examples.MapTrace'`
  */
object MapTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import effectful.EffectfulPulls.Pull
    given Monad[scala.util.control.TailCalls.TailRec] = Monad.tailrecMonad
    val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")

    println("map(_.length)")
    val mapped = numbers.map(_.length).foldWith(PullTrace.console)(List.empty[Int])(_ :+ _).result
    assert(mapped == (4, List(2, 4)))

    println("\nmapOutput(_ * 10)")
    val mappedOutput =
      numbers.mapOutput(_ * 10).foldWith(PullTrace.console)(List.empty[Int])(_ :+ _).result
    assert(mappedOutput == ("done", List(20, 40)))
