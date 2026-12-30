import effectful.EffectfulPulls.{Pull, Stream}

// This version can still describe a source with no effects.
val numbers = Stream.unfold(0)(n => Some((n, n + 1)))
assert(numbers.take(4).toList == List(0, 1, 2, 3))

// uncons returns the head and tail as a result. Emit the head explicitly.
val first = (Pull.Output(7) >> Pull.Output(8)).uncons.flatMap:
  case Left(_) => Pull.done
  case Right((head, _)) => Pull.Output(head)
assert(first.toStream.toList == List(7))
