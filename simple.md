# How a pure pull works

Start with [the pure worksheet](src/main/scala/simple/Example.worksheet.sc) and
keep [SimplePulls.scala](src/main/scala/simple/SimplePulls.scala) open beside it.

## Two kinds of value: outputs (`O`) vs. final result (`R`)

A `Pull[O, R]` is a small program that can emit **zero or more** values of type
`O`. If it terminates, it returns **one** final value of type `R`. Think of a
temperature sensor that emits readings (`Double`) and returns a stop reason
(`String`) when it shuts down. A consumer can fold the readings into a sum while
still receiving the stop reason separately.

```scala
import simple.SimplePulls.Pull

val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
assert(numbers.fold(0)(_ + _) == ("done", 6))
assert(numbers.toList == List(2, 4))
```

The entire pure AST has just three constructors:

| Constructor | Meaning | Output type `O` | Result type `R` |
| --- | --- | --- | --- |
| `Result(r)` | Finish immediately with `r`, emitting nothing | `Nothing` | `R` |
| `Output(o)` | Emit a single element `o`, then finish with `()` | `O` | `Unit` |
| `FlatMap(source, f)` | Run `source` to completion, then continue with `f(r)` | `O` | `R` |

* `Pull.done` abbreviates `Result(())`. Because its output type is `Nothing` and
  `Pull[+O, +R]` is covariant in `O`, `Pull.done` fits into any stream element type.
* `p >> q` is shorthand for `p.flatMap(_ => q)`. Its right-hand side `q` is
  passed **by name**, so sequencing infinite pulls (like `repeat` or `iterate`)
  does not build an infinite structure in memory.

## Follow one call to `step` at a time

`step` advances a pull just enough to return `Either[R, (O, Pull[O, R])]`:

* `Left(r)` means the pull has finished with terminal result `r`.
* `Right((head, tail))` means it emitted one value `head` and left a suspended
  program `tail` for the remaining work.

| Pull being stepped | Observation | Running sum |
| --- | --- | --- |
| `numbers` | `Right((2, tail1))` | `2` |
| `tail1` | `Right((4, tail2))` | `6` |
| `tail2` | `Left("done")` | `6` |

`fold` loops tail-recursively over `step`: on every `Right` it updates the
accumulator with `head` and continues stepping `tail`; on `Left` it returns
`(result, accumulator)`. Summing numbers keeps only one integer in memory,
whereas `toList` retains every emitted element.

## Read the trace

Run `sbt 'runMain TraceExample 1'` to watch the interpreter execute `numbers.foldWith(PullTrace.console)(0)(_ + _)` step by step:

```text
Step FlatMap(FlatMap(Output(2), <then Pull.Output(4)>), <then Pull.Result("done")>)
Reassociate → FlatMap(Output(2), <then Pull.Output(4); then Pull.Result("done")>)
Step FlatMap(Output(2), <then Pull.Output(4); then Pull.Result("done")>)
  Step Output(2)
Keep the continuation on the tail
Right((2, FlatMap(Result(()), <then Pull.Output(4); then Pull.Result("done")>))) → accumulator 2
Step FlatMap(Result(()), <then Pull.Output(4); then Pull.Result("done")>)
  Step Result(())
Resume with () → FlatMap(Output(4), <then Pull.Result("done")>)
Step FlatMap(Output(4), <then Pull.Result("done")>)
  Step Output(4)
Keep the continuation on the tail
Right((4, FlatMap(Result(()), <then Pull.Result("done")>))) → accumulator 6
Step FlatMap(Result(()), <then Pull.Result("done")>)
  Step Result(())
Resume with () → Result("done")
Step Result("done")
Left("done") → finish with ("done", 6)
```

The text in `<...>` says what each `FlatMap` does next. See
[how to read the labels](README.md#how-to-read-the-labels).

Read this trace in four short phases:

1. **Reassociation (lines 1–2).** Because `>>` is left-associative in Scala,
   `Output(2) >> Output(4) >> Result("done")` parses as
   `FlatMap(FlatMap(Output(2), f1), f2)`. Before stepping the inner source, the
   interpreter applies the monad associativity law:
   `(s2.flatMap(g)).flatMap(f)` becomes `s2.flatMap(x => g(x).flatMap(f))`.
   The two continuations merge into one (`<first; second>`) without calling
   either yet, exposing `Output(2)` immediately at the left edge.
2. **Emitting `2` and saving the tail (lines 3–6).** Indented `  Step Output(2)`
   steps the source of `FlatMap`. `Output(2)` returns `Right((2, Result(())))`.
   The enclosing `FlatMap` cannot invoke its continuation yet—if it did, it would
   lose the rest of the pipeline. Instead it logs `Keep the continuation on the tail`
   and hands `Right((2, FlatMap(Result(()), <...>)))` to `foldWith`,
   updating the accumulator to `2`.
3. **Resuming the tail to emit `4` (lines 7–13).** On the next fold iteration,
   stepping `FlatMap(Result(()), <...>)` hits `Result(())`, so the
   interpreter finally runs `then Pull.Output(4)` and reveals
   `FlatMap(Output(4), <then Pull.Result("done")>)`. Stepping that emits `4`, updates the
   accumulator to `6`, and leaves `FlatMap(Result(()), <then Pull.Result("done")>)`.
4. **Reaching `Result("done")` (lines 14–18).** Stepping the final `Result(())`
   invokes the last continuation, returning `Result("done")`. `foldWith` sees
   `Left("done")` and terminates with `("done", 6)`.

> **Experiment:** In [simple/Example.worksheet.sc](src/main/scala/simple/Example.worksheet.sc),
> change `Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")` to
> `Pull.Output(2) >> (Pull.Output(4) >> Pull.Result("done"))` and run
> `stepWith(PullTrace.console)`. The `Reassociate` line disappears while the
> outputs and sum remain identical.

Explore [flatMap associativity and stack safety](flatmap.md) with two to six
nested binds, a trace exercise, and an infinite producer.

## Which value does `flatMap` receive?

It is easy to confuse operations on a pull's **result `R`** with operations on
its **outputs `O`**. Compare all three on `numbers`:

| Operation on `numbers` | What your function receives | Resulting outputs & final result |
| --- | --- | --- |
| `numbers.map(_.length)` | `"done"` (the final result `R`) | outputs `2, 4`; result `4` |
| `numbers.mapOutput(_ * 2)` | `2`, then `4` (each output `O`) | outputs `4, 8`; result `"done"` |
| `numbers.flatMap(r => Pull.Output(r.length))` | `"done"` (the final result `R`) | outputs `2, 4, 4`; result `()` |

## Implement consumers with `uncons`

`uncons` moves a pull's next observation (`Either[R, (O, Pull[O, R])]`) into
the **result** position of a zero-output pull (`Pull[Nothing, ...]`). That lets
a downstream `flatMap` inspect `head` and decide whether to emit it, transform
it, drop it, or halt early:

```scala
import simple.SimplePulls.{Pull, Stream}

def copyOutputs(p: Pull[Int, Unit]): Pull[Int, Unit] =
  p.uncons.flatMap:
    case Left(_) => Pull.done
    case Right((head, tail)) => Pull.Output(head) >> copyOutputs(tail)

assert(copyOutputs(Stream(1, 2, 3).toPull).toList == List(1, 2, 3))
```

* Emit `Output(f(head))` instead of `Output(head)` → `mapOutput`.
* Emit `if p(head) then Output(head) else Pull.done` → `filter`.
* Return `Result(None)` once a counter hits `0` without calling `uncons` → `take`.

## Watch demand stop early

In `SimplePulls`, `uncons` is defined as `Pull.done >> Result(step)`, where the
inner `step` is silent. In Stage 2 ([EffectfulPulls.scala](src/main/scala/effectful/EffectfulPulls.scala)),
`Uncons` becomes an explicit AST node, so `PullTrace` can follow demand all the
way down through every stage—even on a completely pure stream (`Stream[Nothing1, Int]`)!

Run `sbt 'runMain TraceExample 2'` to trace `Stream(1, 2, 3, 4, 5, 6).filter(_ % 2 == 0).take(2)`:

```text
Step FlatMap(Uncons(FlatMap(Uncons(FlatMap(Output(1), <then fromList(tl)>)), <filter>)), <take; map>)
  Step Uncons(...)                 ← take asks filter for element #1
    Step FlatMap(Uncons(...))
      Step Uncons(...)             ← filter asks source for its next element
        Step FlatMap(Output(1), <then fromList(tl)>)
          Step Output(1)           ← source emits 1
      Uncons returns Right((1, ...)) as a result
    Resume with Right((1, ...)) → FlatMap(Result(()), <then tl.filter(p)>)   ← 1 is odd: dropped!
    ...
        Resume with () → FlatMap(Output(2), <then fromList(tl)>)
          Step Output(2)           ← source emits 2
      Uncons returns Right((2, ...)) as a result
    Resume with Right((2, ...)) → FlatMap(Output(2), <then tl.filter(p)>)    ← 2 is even: forwarded!
  Uncons returns Right((2, ...)) as a result
Right((2, FlatMap(Result(()), <then tl.take(n - 1); map>))) → accumulator List(2)   ← budget: 2 → 1
```

On the next consumer request, `filter` pulls `3` (odd → `Result(())`, dropped)
and then `4` (even → forwarded to `take`, updating the accumulator to
`List(2, 4)` and lowering the budget to `0`). Look at the very end of Trace 2:

```text
Right((4, FlatMap(Result(()), <then tl.take(n - 1); map>))) → accumulator List(2, 4)
Step FlatMap(Result(()), <then tl.take(n - 1); map>)
  Step Result(())
Resume with () → FlatMap(Result(None), <map>)
Step FlatMap(Result(None), <map>)
  Step Result(None)
Resume with None → Result(())
Step Result(())
Left(()) → finish with ((), List(2, 4))
```

Notice what **never appears anywhere in the trace**: `Output(5)` and `Output(6)`!
Because `take(0)` immediately returns `Result(None)` without calling `uncons`,
the upstream source is never stepped again.

## Why `take` returns `Option[R]`

Look at why `take(0)` returned `Result(None)` in the trace above:

| Request on `Stream(1, 2, 3).toPull` | Emitted outputs | Final result `R` | Extra source step? |
| --- | --- | --- | --- |
| `take(0)` | none | `None` | No |
| `take(2)` | `1, 2` | `None` | No |
| `take(3)` | `1, 2, 3` | `None` | No |
| `take(4)` | `1, 2, 3` | `Some(())` | Yes (observes `Left(())`) |

When `take(3)` emits the third element, its remaining budget becomes `0`. Checking
whether the source happened to end right after `3` would force one more `step`—which,
for an effectful source, could trigger an unwanted network or file read! Returning
`None` means "the consumer's budget ran out"; `Some(r)` means "the source itself
exhausted first with result `r`."

## From `Pull` to `Stream` and `Pipe`

`Stream[O]` is an opaque alias for `Pull[O, Unit]`. Use `toPull` whenever you
care about a pull's terminal result `R`, and `toStream` when working with
element pipelines:

* **`Stream.flatMap` ≠ `Pull.flatMap`.** `Pull.flatMap` chains a pull's *single
  final result* `R`. `Stream.flatMap` calls `flatMapOutput`, which replaces
  *every emitted element* `O` with a sub-stream and concatenates them in order.
* **`++`** consumes the left stream completely before stepping the right stream.
* **`unfold`** threads state through `R => Either[R, (O, R)]`: `Right((o, next))`
  emits and continues, `Left(r)` stops. (Its first call to `f(init)` happens on
  construction, so keep `f` pure.)
* **Stateful combinators** (`count`, `tally`, `mapAccumulate`, `slidingMean`)
  all follow the same `uncons.flatMap` loop, threading immutable state across
  tails without mutating shared variables.
* **`takeWhile` & `dropWhile`** return the *remaining pull* (including the
  boundary element) as their terminal result `R`. That is how
  `SimplePullExamples.takeThrough` includes the first failing element:
  `takeWhile(f).flatMap(remainder => remainder.take(1))`.
* **`Pipe[-I, +O]`** is simply `Stream[I] => Stream[O]`, so stages compose
  left-to-right with `andThen` (e.g., `trimmed andThen nonEmpty andThen nonComment`).

Next: [add effects, error recovery, and resource scopes](effectful.md).
