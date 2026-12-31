package examples

import tracing.PullTrace

/**
  * Example 1: Shows how `>>` builds left-nested `FlatMap`s, how the interpreter reassociates them
  * before stepping, how continuations stay attached to the tail, and how emitted outputs (2, 4)
  * are kept separate from the terminal result ("done").
  *
  * Run it alone: `sbt 'runMain examples.ReassociationTrace'`
  */
object ReassociationTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import simple.SimplePulls.Pull
    val numbers  = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
    val observed = numbers.foldWith(PullTrace.console)(0)(_ + _)
    assert(observed == ("done", 6) && observed == numbers.fold(0)(_ + _))
