# From a pull to a running program

The [pure interpreter](simple.md) can answer a request directly. A file
reader may need to perform a read before it can answer. This chapter follows
one request through three versions of the interpreter.

## Represent a read

In [EffectfulPulls](src/main/scala/effectful/EffectfulPulls.scala),
`Pull[F, O, R]` adds `F[_]`, a type constructor. Choose `IO` for `F`
and a read that produces an integer has type `IO[Int]`. The pull still
has an output type `O` and a final result type `R`.

| Expression | Output | Final result |
| --- | --- | --- |
| `Pull.Result(9)` | none | 9 |
| `Pull.Output(9)` | 9 | `()` |
| `Pull.Eval(IO.now(9))` | none | 9 after evaluation |
| `Stream.eval(IO.now(9)).toPull` | 9 after evaluation | `()` |

The last row expands to `Pull.Eval(action).flatMap(Pull.Output(_))`.
The continuation turns the result of the action into an output. This
distinction explains why collecting the outputs of `Eval` alone gives
an empty list even if the action produces a useful result.

The pure case is still available. `Nothing1[A]` is an alias for `Nothing`,
so no action of that type can be supplied. The pure overload of `toList`
uses the local trampoline interpreter to return a list directly.
Try the [pure worksheet](src/main/scala/effectful/Example.worksheet.sc)
before adding a runtime.

## Interpret one step

Ignoring the widening parameters, `step` now produces
`F[Either[R, (O, Pull[F, O, R])]]`. Read from the outside in.

1. `F` controls how to obtain the observation. The interpreter uses
   [Monad](src/main/scala/iomonad/Monad.scala) to lift an answer with
   `unit` and to sequence dependent actions with `flatMap`.
2. The inner `Either` still distinguishes completion from output. For
   `Eval(action)`, mapping `Left` over the action gives a completed result.
3. For `FlatMap(source, f)`, the outer `flatMap` waits for the observation.
   On completion the interpreter calls `f` once. On output it passes the
   head on and attaches `f` to the tail.
4. `Uncons(source)` steps the source inside `F` and returns that observation
   as its own result. For example, an inner `Right((7, tail))` becomes
   `Left(Right((7, tail)))`. The outer pull finished. The inner source
   still has a tail. A consumer can discard that tail to stop early.

There are two different operations named `flatMap` here. One sequences
actions inside `F`. The other builds a node in the pull program. Stream
`flatMap` adds a third use, replacing each emitted element with a stream.

## Watch uncons inspect a read

Run `sbt 'runMain TraceExample'`. In the second example, a read returns 7.
The source emits that number. The consumer inspects the first output and
multiplies it by ten. Watch where the effect starts in this excerpt.

```text
      Step Eval(<action>)
Run IO
      Action returned 7
    Resume with 7 → Output(7)
    Step Output(7)
  Uncons returns Right((7, Result(()))) as a result
Resume with Right((7, Result(()))) → Output(70)
Step Output(70)
Right((70, Result(()))) → accumulator 70
```

* **Before execution**, the interpreter can inspect `Eval` while assembling
  an IO program. The line `Step Eval(<action>)` means it found a suspended
  action. The counter is still zero.
* **During execution**, the action returns 7. The first continuation turns
  that result into an output. The indented `Output(7)` belongs to the source.
* **At the boundary**, `Uncons` packages the observation as a result.
  The second continuation receives both 7 and the tail. It discards the
  tail and emits 70. The outer fold therefore adds 70 exactly once.

Try replacing `Pull.Output(head * 10)` with `Pull.Output(head)` and updating
the expected sum. Which lines change? The read and first continuation
should be identical. The example checks that each runs once in both the
silent and traced executions.

The trace is a diagnostic side effect. `PullTrace.console` writes to
standard output. `PullTrace(line => ...)` sends each line to your own
callback. Choose small inputs with simple values, since displaying an
output or accumulator can call its string representation. The renderer
limits nesting and hides action and continuation internals.

## Predict the reads

```scala
import effectful.EffectfulPulls.Stream
import iomonad.IO
import java.util.concurrent.Executors

val pool = Executors.newFixedThreadPool(2)
try
  var reads = 0
  val read = IO { reads += 1; reads }
  val program = Stream.eval(read).repeat.map(_ * 10).take(3).toList
  assert(reads == 0)
  assert(program.unsafeRunSync(pool) == List(10, 20, 30))
  assert(reads == 3)
finally pool.shutdown()
```

`IO.apply` takes its argument by name. Each time the interpreter evaluates
`read`, the counter advances. `IO.now` takes a value that has already been
computed. Replacing `IO` with `IO.now` above would increment the counter
once during construction and repeat the value 1 three times.

| Consumer request | Read result | Mapped output | Remaining budget |
| --- | --- | --- | --- |
| first | 1 | 10 | 2 |
| second | 2 | 20 | 1 |
| third | 3 | 30 | 0 |
| check for completion | no read | none | 0 |

The effectful `toList` returns `IO[List[Int]]`. `unsafeRunSync` interprets
that description and waits for the result. The executor belongs to the
caller, so the example shuts it down in `finally`. A pool of two threads
does not make the mapping parallel. Each step depends on the previous one.

The [IO worksheet](src/main/scala/effectful/Example2.worksheet.sc) changes
`map` to `mapEval`. Use `map` for a function `A => B` and `mapEval` for
`A => F[B]`. Using `map` with an IO-producing function would emit IO values
without executing those inner actions.

| Consumer | Result for `Stream[IO, Int]` | What it retains |
| --- | --- | --- |
| `toList` | `IO[List[Int]]` | every output |
| `fold(0)(_ + _)` | `IO[Int]` | the running sum |
| `run` | `IO[Unit]` | no output values |

For another run, construct a fresh terminal action. The teaching
implementation allocates mutable list builders and resource scopes when
building folds. Reusing the same collected action can reuse that state.

## Recovering from a failure

[ErrorHandling](src/main/scala/errorhandling/ErrorHandling.scala) adds
`Error` and `Handle`. Finishing normally, even with an empty stream, is
different from failing. In particular, `Left(result)` from `step` still
means normal completion. A failure travels through `F`.

[Task](src/main/scala/iomonad/Task.scala) wraps `IO[Try[A]]`.
`Task(expression)` evaluates the expression inside `Try`. A nonfatal
exception there becomes `Failure`. `Task.raiseError` creates a failed task
directly. [MonadThrow](src/main/scala/iomonad/MonadThrow.scala) supplies
`attempt` to inspect success or failure as data and `raiseError` to propagate
a failure. Keep fallible work inside `Task`. Throwing while constructing
a stream can bypass its handler.

```scala
import errorhandling.ErrorHandling.Stream
import iomonad.Task
import java.util.concurrent.Executors

val pool = Executors.newFixedThreadPool(2)
try
  val error = new IllegalArgumentException("invalid reading")
  val source = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](error)
  val recovered = source.handleErrorWith(_ => Stream.eval(Task.now(-1)))
  assert(recovered.toList.unsafeRunSync(pool) == List(1, -1))
finally pool.shutdown()
```

The first step succeeds and emits 1. The interpreter wraps the remaining
tail in the handler, so the next step is still protected. When that step
fails, the handler supplies a replacement stream. The consumer has already
seen 1 and now receives -1. The failed source is neither retried nor resumed.
The sentinel is useful for demonstration. In a real data format, -1 might
be a valid reading, so choose an explicit error representation if needed.

## Closing a resource

[Resources](src/main/scala/resources/Resources.scala) associates a cleanup
action with a scope. Follow the [resource worksheet](src/main/scala/resources/Example.worksheet.sc)
to see the order of events without opening a real file.

1. `Stream.resource(acquire)(release)` describes acquisition. If the
   consumer takes zero elements, acquisition never happens.
2. After a successful acquisition, `OpenScope` registers the release
   action in a child scope. The stream emits the acquired value. Use
   `flatMap` to consume it while the scope remains live.
3. `WithScope` records the scope identifiers on the tail so later steps
   can find the active scope and return to its parent.
4. `fold` tracks the active scope, remaining pull and accumulator. Each
   output updates the accumulator. For `fold(1)(_ + _)` over 2, 3 and 4,
   the successive totals are 3, 6 and 10.
5. The root scope closes after the traversal succeeds or reports failure.
   It closes children in reverse registration order before running its own
   finalizer. Closing a closed scope does nothing. If a finalizer fails,
   cleanup continues and reports the first cleanup failure, which can mask
   the original failure.

| Worksheet case | Result | Recorded events |
| --- | --- | --- |
| `take(0)` | empty list | none |
| `take(1)` | `List(7)` | open, close |
| failed `mapEval` | original failure | open, close |
| `drain.toList` | empty list | open, close |

`drain` suppresses outputs while still traversing the source. `take(0)`
skips it. This is why two identical empty lists can have different
resource histories. A cleanup action appended with `++` can be skipped
when a consumer stops early. A registered finalizer remains reachable
from the root scope.

## Follow a temperature through the pipeline

`ResourcesExample.conversion` composes functions with `andThen`. The order
matters. Trimming makes a leading space before a comment harmless. Removing
empty strings before checking `charAt(0)` makes that access valid.

| Input | Decision | Output |
| --- | --- | --- |
| `" 32 "` | trim, parse and convert | `"0.0"` |
| `""` | skip empty input | none |
| `"# skip"` | skip a comment | none |
| `"bad"` | `toDoubleOption` gives `None` | none |
| `"212"` | convert with `(5.0 / 9.0) * (f - 32.0)` | `"100.0"` |
| `"50"` | the downstream limit is already satisfied | none |

The resource version returns strings ready for `writeLines`. The pure
version in `SimplePullExamples` returns doubles. In `Main` the input is
already in memory and the event log stands in for file access. With a
file, `ResourcesExample.lines` acquires a `Source`, gets its iterator and
emits lines while the source is open. Consume those lines inside the
stream. Collecting open handles for later use can leave you with closed
handles. The writer opens a real output path and may overwrite it.

## Where execution happens

[IO](src/main/scala/iomonad/IO.scala) represents a computation as
`Free[Par, A]`. [Free](src/main/scala/iomonad/Free.scala) stores a returned
value, a suspended operation or a continuation. Its interpreter simplifies
the continuation structure, then delegates suspended work to
[Nonblocking.Par](src/main/scala/parallelism/Nonblocking.scala).
This is the same idea as storing a pull before stepping it. One interpreter
decides which output is needed next. The other executes the actions needed
to obtain it.

See the [FS2 comparison](fs2.md) for the limits of this model.
