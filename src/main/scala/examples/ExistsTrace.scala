package examples

import tracing.PullTrace

/**
  * Example 34: Is there a number above 1? Read everything, or stop at the first match.
  *
  * `exists` emits the answer so far for every element, so it reads the whole source. `existsHalting`
  * emits one answer and stops asking once it is `true`. Compare the `Event` lines of the two parts.
  *
  * In this stage `uncons` runs its inner step without a trace, so the steps of the source are not
  * shown. The events show when it is asked. The first event comes before the first step, because `unfold`
  * calculates its first value while the stream is built.
  *
  * Run it alone: `sbt 'runMain examples.ExistsTrace'`
  */
object ExistsTrace:

  def main(args: Array[String]): Unit = run()

  def run(): Unit =
    import simple.SimplePullExamples
    import simple.SimplePulls.{Pull, Stream}
    val trace          = PullTrace.console
    var askedPositions = List.empty[Int]

    def numbers: Stream[Int] =
      Pull
        .unfold(1) { position =>
          askedPositions = askedPositions :+ position
          trace.log(s"Event: source asked for number $position")
          if position <= 4 then Right((position, position + 1)) else Left(position)
        }
        .map(_ => ())
        .toStream

    println("exists: reads everything")
    val runningAnswers = SimplePullExamples.exists[Int](_ > 1)(numbers).toListWith(trace)
    assert(runningAnswers == List(false, false, true, true, true))
    assert(askedPositions == List(1, 2, 3, 4, 5))

    askedPositions = Nil
    println("\nexistsHalting: stops at the first match")
    val finalAnswer = SimplePullExamples.existsHalting[Int](_ > 1)(numbers).toListWith(trace)
    assert(finalAnswer == List(true))
    assert(askedPositions == List(1, 2))
