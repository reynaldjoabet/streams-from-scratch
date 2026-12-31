package examples

import tracing.PullTrace

/**
  * Example 12: The same outputs as example 1, but grouped to the right.
  *
  * There is no `Reassociate` line: the next output is already at the left edge, so there is nothing
  * to rewrite.
  *
  * Run it alone: `sbt 'runMain examples.RightNestedTrace'`
  */
object RightNestedTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import simple.SimplePulls.Pull
    var lines    = List.empty[String]
    val trace    = PullTrace { line => lines = lines :+ line; println(line) }
    val numbers  = Pull.Output(2) >> (Pull.Output(4) >> Pull.Result("done"))
    val observed = numbers.foldWith(trace)(0)(_ + _)
    assert(observed == ("done", 6))
    assert(!lines.exists(_.trim.startsWith("Reassociate")))
