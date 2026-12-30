import simple.SimplePulls.{Pull, Stream}

// A pull emits integers and finishes with a separate string.
val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
// Pause after one output. The remaining 4 is still behind a continuation.
import tracing.PullTrace
val observation = numbers.stepWith(PullTrace.console)
assert(observation.exists { case (head, tail) =>
  head == 2 && tail.fold(0)(_ + _) == ("done", 4)
})
assert(numbers.foldWith(PullTrace.console)(0)(_ + _) == ("done", 6))
assert(numbers.fold(0)(_ + _) == ("done", 6))
assert(numbers.map(_.length).fold(0)(_ + _) == (4, 6))
assert(numbers.mapOutput(_ * 2).toList == List(4, 8))

// Inspect one output, then rebuild the stream without losing that output.
def copyOutputs(p: Pull[Int, Unit]): Pull[Int, Unit] =
  p.uncons.flatMap:
    case Left(_) => Pull.done
    case Right((head, tail)) => Pull.Output(head) >> copyOutputs(tail)

val input = Stream(1, 2, 3)
assert(copyOutputs(input.toPull).toList == List(1, 2, 3))
assert(input.toPull.count.toList == List(0, 1, 2, 3))
assert(input.toPull.take(3).fold(0)(_ + _) == (None, 6))
assert(input.toPull.take(4).fold(0)(_ + _) == (Some(()), 6))

// The same outputs survive either grouping of flatMap.
val left = (Pull.Output(1) >> Pull.Output(2)) >> Pull.Output(3)
val right = Pull.Output(1) >> (Pull.Output(2) >> Pull.Output(3))
assert(left.toList == right.toList)
assert(Pull.iterate(1)(_ + 1).filter(_ % 2 == 0).take(3).toList == List(2, 4, 6))
