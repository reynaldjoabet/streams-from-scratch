package examples

import java.util.concurrent.ExecutorService

import iomonad.IO
import tracing.PullTrace

/**
  * Example 20: `unfoldEval` reads pages until there are no more, as you would from a web API.
  *
  * Each page is one `IO`, and a page is read only after the previous one has been emitted.
  *
  * Run it alone: `sbt 'runMain examples.UnfoldEvalTrace'`
  */
object UnfoldEvalTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import effectful.EffectfulPulls.Stream
    val pages = Map(1 -> "first page", 2 -> "second page")
    var reads = List.empty[Int]
    val trace = PullTrace.console
    val source = Stream.unfoldEval(1) { number =>
      IO {
        reads = reads :+ number
        trace.log(s"Event: read page $number")
        pages.get(number).map(page => (page, number + 1))
      }
    }
    val program = source.toListWith(trace)
    assert(reads.isEmpty)
    trace.log("Run IO")
    assert(program.unsafeRunSync(pool) == List("first page", "second page"))
    assert(reads == List(1, 2, 3))
