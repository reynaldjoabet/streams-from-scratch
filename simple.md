# How a pure pull works

Start with [the worksheet](src/main/scala/simple/Example.worksheet.sc) and
keep [SimplePulls.scala](src/main/scala/simple/SimplePulls.scala) open beside it.

## Two kinds of value

A `Pull[O, R]` can emit zero or more values of type `O`. If it finishes, it
returns one value of type `R`. A temperature sensor might emit numbers and
return a reason for stopping. A consumer can sum the readings and keep that
reason separately.

```scala
import simple.SimplePulls.Pull

val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
assert(numbers.fold(0)(_ + _) == ("done", 6))
assert(numbers.toList == List(2, 4))
```

`Output(2)` emits 2 and leaves a tail that finishes with `()`, the sole
value of `Unit`. `Result("done")` finishes without emitting anything.
`Pull.done` abbreviates `Result(())`. Its output type is `Nothing` because it
cannot emit a value. Covariance lets us use it wherever a pull emitting
integers or strings is expected.

`p >> q` means `p.flatMap(_ => q)`. It keeps the outputs of `p`, ignores
its final result and continues with `q`. The right operand is passed by name,
so constructing the sequence need not construct the whole tail.

## Follow one call to step at a time

`step` returns `Either[R, (O, Pull[O, R])]`. Here `Left` means finished.
`Right` gives a single output and a program for the remaining work.

| Pull being stepped | Observation | Sum after this step |
| --- | --- | --- |
| `numbers` | `Right((2, tail1))` | 2 |
| `tail1` | `Right((4, tail2))` | 6 |
| `tail2` | `Left("done")` | 6 |

The tail names stand for suspended continuations. `fold` starts with 0,
applies the combining function on each `Right`, then returns the result
and accumulator on `Left`. `toList` uses a list builder as its accumulator
and discards the final result. A sum can keep a single number in memory.
Collecting a list retains every output.

## Read the trace

Run `sbt 'runMain TraceExample'` and look at the first six lines after
the heading. The input is the same `numbers` pull as above.

```text
Step FlatMap(FlatMap(Output(2), <continue>), <continue>)
Reassociate → FlatMap(Output(2), <continue>)
Step FlatMap(Output(2), <continue>)
  Step Output(2)
Keep the continuation on the tail
Right((2, FlatMap(Result(()), <continue>))) → accumulator 2
```

Each `Step` names the node being inspected. Indentation marks a request
to step a source. Read the last line as the answer to the outermost request.
Only one number has reached the sum.

**Where did the second FlatMap go?** Each `<continue>` stands for a stored
function. Initially there are two, one to emit 4 and one to finish with
`"done"`. Reassociation combines them into one function that will construct
the remaining work when called. The trace can show a function's position
without calling it to find out what it will return.

**Why is there a Result in the tail?** The first `Output` has finished
its own job. Its result is `()`. The enclosing `FlatMap` still has work
to do. The next request steps `Result(())`, passes `()` to the saved
function, and reveals `FlatMap(Output(4), <continue>)`. Only after the
second output does the last continuation return `Result("done")`.

Try the first observation in isolation in the worksheet. Change the
grouping to `Pull.Output(2) >> (Pull.Output(4) >> Pull.Result("done"))`.
The initial reassociation disappears. The outputs and sum stay the same.

`stepWith` returns the observation to the caller. `foldWith` also logs
each observation and the updated accumulator. In this simple version
`uncons` embeds an ordinary `step` inside a delayed result. For a trace
that follows the inner request explicitly, continue to the
[effectful version](effectful.md#watch-uncons-inspect-a-read).

## Which value does flatMap receive?

| Operation on `numbers` | What the function receives | What changes |
| --- | --- | --- |
| `map(_.length)` | `"done"` | The result becomes 4 |
| `mapOutput(_ * 2)` | 2 and then 4 | The outputs become 4 and 8 |
| `flatMap(r => Pull.Output(r.length))` | `"done"` | A third output, 4, follows the first two |

`FlatMap(source, f)` stores a function to run when the source finishes.
If the source emits a head, the interpreter keeps `f` on the tail.
Applying `f` immediately would lose the remaining work. When the source
finishes, the interpreter steps `f(result)`.

For a nested source the interpreter rewrites
`(p.flatMap(g)).flatMap(f)` as `p.flatMap(x => g(x).flatMap(f))`.
Both run `p`, then `g`, then `f`. The second form lets the interpreter
inspect `p` without first descending the whole left side. This is the
associativity law in use. The fold loop is tail-recursive. That fact alone
does not guarantee stack safety for every user function or nested program.

## Implement a consumer with uncons

`uncons` puts the next observation in the **result** of another pull.
Its output type is `Nothing`. This gives the next function a choice about
what to emit. The worksheet uses that choice to copy a stream.

```scala
import simple.SimplePulls.{Pull, Stream}

def copyOutputs(p: Pull[Int, Unit]): Pull[Int, Unit] =
  p.uncons.flatMap:
    case Left(_) => Pull.done
    case Right((head, tail)) => Pull.Output(head) >> copyOutputs(tail)

assert(copyOutputs(Stream(1, 2, 3).toPull).toList == List(1, 2, 3))
```

On the first request, `uncons` reveals 1 and the tail. `Output` forwards
1. The recursive call waits behind `>>` until another request arrives.
Replacing `Output(head)` with `Pull.done` for odd heads gives a filter.
Returning `Pull.done` without continuing ends the entire stream.

## Why take returns an Option

`take(n)` must decide whether to request another output. With a budget
of zero it immediately returns `None`. With budget remaining, it can
observe completion and return `Some(result)`.

| Request on `Stream(1, 2, 3).toPull` | Outputs | Result |
| --- | --- | --- |
| `take(0)` | none | `None` |
| `take(2)` | 1, 2 | `None` |
| `take(3)` | 1, 2, 3 | `None` |
| `take(4)` | 1, 2, 3 | `Some(())` |

The third request uses up its budget exactly. Discovering the end would
require an extra step, potentially an expensive read in the next chapter.
`None` tells us only that the consumer stopped.

## From pulls to pipelines

`Stream[O]` is an opaque `Pull[O, Unit]`. Use `toPull` when the final result
matters. Use `toStream` on a unit-result pull to work with outputs.
Stream `flatMap` replaces each output with a stream and concatenates those
streams. The underlying operation is `flatMapOutput`.

* `++` consumes the left stream before starting the right. An endless
  left side prevents the right side from running.
* `unfold` uses state to generate values. `Right((output, nextState))`
  continues and `Left(result)` stops. The first call to the transition
  function happens during construction, so keep it pure.
* `count` emits an initial 0 and an updated count for every input.
  `tally` generalizes that pattern with a monoid, which supplies a starting
  value and an associative operation. `mapAccumulate` lets the state and
  emitted value have different types.
* `takeWhile` returns the remaining pull, including the first rejected
  element. `SimplePullExamples.takeThrough` consumes one more element
  from that remainder to include the boundary in its output.
* A `Pipe[I, O]` is a function from `Stream[I]` to `Stream[O]`.
  `nonEmpty andThen lowerCase` first removes empty strings and then
  lowercases each survivor.

Try `Pull.iterate(1)(_ + 1).filter(_ % 2 == 0).take(3).toList`.
It produces `List(2, 4, 6)`. Without the limit the list would never finish.
Even with a limit, a filter that rejects every value of an infinite source
can keep searching forever.

Next, [make each read an effect](effectful.md).
