# From a pure pull to effects, errors, and resources

In [simple.md](simple.md), `step` answered every request immediately. Real data
sources—sockets, counters, databases, files—must perform an effect before they
know the next element, can fail mid-stream, and own handles that must be closed
even if a consumer stops early.

This guide traces one request through Stages 2, 3, and 4 using real output from
[TraceExample.scala](src/main/scala/TraceExample.scala).

---

## Stage 2: Representing an effectful read

In [EffectfulPulls.scala](src/main/scala/effectful/EffectfulPulls.scala),
`Pull[F, O, R]` adds an effect type constructor `F[_]` (such as
[IO](src/main/scala/iomonad/IO.scala)) and two new AST constructors:

* `Eval(action: F[R])` — evaluates `action` when stepped and returns its value
  as the pull's **terminal result** `R` (emitting zero outputs).
* `Uncons(source)` — steps `source` inside `F` and delivers the observation as
  its own terminal result.

| Expression | Output `O` | Terminal result `R` |
| --- | --- | --- |
| `Pull.Result(9)` | none | `9` |
| `Pull.Output(9)` | `9` | `()` |
| `Pull.Eval(IO.now(9))` | none | `9` (after running `IO`) |
| `Stream.eval(IO.now(9)).toPull` | `9` (after running `IO`) | `()` |

`Stream.eval(action)` is simply `Pull.Eval(action).flatMap(Pull.Output(_))`:
`Eval` computes the value as a result, and `flatMap(Output(_))` turns that
result into an emitted element. Pure streams still live in the same type using
`F = Nothing1` (evaluated via a stack-safe trampoline in
[effectful/Example.worksheet.sc](src/main/scala/effectful/Example.worksheet.sc)).

### How `step` interprets effects

`step` now returns `F[Either[R, (O, Pull[F, O, R])]]`. Notice the two distinct
`flatMap` operations working together:

1. **`F.flatMap`** (from [Monad](src/main/scala/iomonad/Monad.scala)) sequences
   effectful steps at runtime.
2. **`Pull.FlatMap`** is a data constructor in the pull AST.
   (`Stream.flatMap` is a third operation, expanding each emitted element into a
   sub-stream.)

When `step` sees `Eval(action)`, it returns `action.map(Left(_))`—no effect runs
yet. When it sees `Uncons(source)`, it calls `source.step.map(s => Left(s))`,
wrapping the inner `Either` inside an outer `Left` so the caller's `FlatMap` can
inspect it.

### Watch `uncons` inspect a read

Run `sbt 'runMain TraceExample 3'`. Here `source` evaluates one `IO` read
returning `7` and emits it; `first` inspects `source.uncons`, discards the tail,
and emits `head * 10`:

```text
Step FlatMap(Uncons(FlatMap(Eval(<action>), <emit the reading>)), <emit head * 10>)
  Step Uncons(FlatMap(Eval(<action>), <emit the reading>))
    Step FlatMap(Eval(<action>), <emit the reading>)
      Step Eval(<action>)
Run IO
      Action returned 7
    Resume with 7 → Output(7)
    Step Output(7)
  Uncons returns Right((7, Result(()))) as a result
Resume with Right((7, Result(()))) → Output(70)
Step Output(70)
Right((70, Result(()))) → accumulator 70
Step Result(())
Left(()) → finish with ((), 70)
```

Look closely at where `Run IO` appears in the log:

1. **Before `Run IO` (description time).** Calling `first.foldWith(trace)(0)(_ + _)`
   walks the AST down to `Step Eval(<action>)` and attaches `.map` / `.flatMap`
   callbacks to build an `IO` description. At the `Run IO` line, `reads == 0` and
   `resumes == 0`—not a single side effect has executed!
2. **After `Run IO` (execution time).** `unsafeRunSync(pool)` runs the suspended
   `IO`, producing `Action returned 7`. The source's continuation resumes with
   `7` and emits `Output(7)`.
3. **Crossing the `Uncons` boundary.** `Uncons` packages `Right((7, Result(())))`
   as a *result* for the outer `FlatMap`. That continuation discards the tail and
   emits `Output(70)`, so `foldWith` adds `70` and finishes with `((), 70)`.

### Trace an infinite `IO` stream

Run `sbt 'runMain TraceExample 4'` to watch `Stream.eval(read).repeat.map(_ * 10).take(2)`:

```scala
var reads = 0
val read = IO { reads += 1; reads }
val program = Stream.eval(read).repeat.map(_ * 10).take(2).toListWith(trace)
assert(reads == 0)
trace.log("Run IO")
val values = program.unsafeRunSync(pool)
assert(values == List(10, 20) && reads == 2)
```

Key lines from the real trace:

```text
        Step FlatMap(Eval(<action>), <Pull.Output(_); then repeat>)
          Step Eval(<action>)
Run IO
          Action returned 1
        Resume with 1 → FlatMap(Output(1), <then repeat>)
          Step Output(1)
      Uncons returns Right((1, ...)) as a result
    Resume with Right((1, ...)) → FlatMap(Output(10), <then tl.mapOutput(f)>)
Right((10, FlatMap(Result(()), <then tl.take(n - 1); map>))) → accumulator List(10)
...
          Step Eval(<action>)
          Action returned 2
        Resume with 2 → FlatMap(Output(2), <then repeat>)
          Step Output(2)
      Uncons returns Right((2, ...)) as a result
    Resume with Right((2, ...)) → FlatMap(Output(20), <then tl.mapOutput(f)>)
Right((20, FlatMap(Result(()), <then tl.take(n - 1); map>))) → accumulator List(10, 20)
Step FlatMap(Result(()), <then tl.take(n - 1); map>)
  Step Result(())
Resume with () → FlatMap(Result(None), <map>)
Step FlatMap(Result(None), <map>)
  Step Result(None)
Resume with None → Result(())
Step Result(())
Left(()) → finish with ((), List(10, 20))
```

| Consumer request | `IO` read result | After `map(_ * 10)` | Remaining `take` budget |
| --- | --- | --- | --- |
| Request 1 | `1` | `10` | `1` |
| Request 2 | `2` | `20` | `0` |
| Next fold check | *no read* | none (`Result(None)`) | `0` |

> **Watch out for `IO.now` vs. `IO { ... }`:** `IO.apply` takes its body by name,
> so each step re-runs `reads += 1`. `IO.now(...)` evaluates eagerly during
> construction and would repeat `1` forever.
>
> **Watch out for `map` vs. `mapEval`:** See
> [effectful/Example2.worksheet.sc](src/main/scala/effectful/Example2.worksheet.sc).
> Use `map` for pure `A => B` and `mapEval` for effectful `A => F[B]`; passing an
> `IO`-returning function to `map` emits unexecuted `IO` values.

---

## Stage 3: Recovering from a failure

[ErrorHandling.scala](src/main/scala/errorhandling/ErrorHandling.scala) upgrades
the effect constraint from `Monad` to
[MonadThrow](src/main/scala/iomonad/MonadThrow.scala) (backed by
[Task](src/main/scala/iomonad/Task.scala), an opaque `IO[Try[A]]`) and adds two
AST constructors:

* `Error(t: Throwable)` — fails the current step with `F.raiseError(t)`.
* `Handle(source, handler)` — runs `source`, catching failures from either
  `Error(t)` or a failed `Eval(action)` and switching to `handler(t)`.

Normal completion (`Left(result)`) is distinct from failure, which travels
through `F`. Keep fallible expressions inside `Task { ... }` rather than throwing
during stream construction (an exception thrown while building the AST escapes
before `Handle` is even constructed).

### Trace mid-stream error recovery

Run `sbt 'runMain TraceExample 5'` (or open
[errorhandling/Example.worksheet.sc](src/main/scala/errorhandling/Example.worksheet.sc)):

```scala
val failure = new IllegalArgumentException("invalid reading")
val source = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](failure)
val recovered = source.handleErrorWith(_ => Stream.eval(Task.now(-1)))
```

Here is the complete trace produced by `recovered.toListWith(PullTrace.console)`:

```text
Step Handle(FlatMap(FlatMap(Eval(<action>), <Pull.Output(_)>), <then that>), <_ => Stream.eval(Task.now(-1))>)
  Step FlatMap(FlatMap(Eval(<action>), <Pull.Output(_)>), <then that>)
  Reassociate → FlatMap(Eval(<action>), <Pull.Output(_); then that>)
  Step FlatMap(Eval(<action>), <Pull.Output(_); then that>)
    Step Eval(<action>)
Run Task
    Action returned 1
  Resume with 1 → FlatMap(Output(1), <then that>)
  Step FlatMap(Output(1), <then that>)
    Step Output(1)
  Keep the continuation on the tail
Keep the handler on the tail
Right((1, Handle(FlatMap(Result(()), <then that>), <_ => Stream.eval(Task.now(-1))>))) → accumulator List(1)
Step Handle(FlatMap(Result(()), <then that>), <_ => Stream.eval(Task.now(-1))>)
  Step FlatMap(Result(()), <then that>)
    Step Result(())
  Resume with () → Error(IllegalArgumentException: invalid reading)
  Step Error(IllegalArgumentException: invalid reading)
  Raise error IllegalArgumentException: invalid reading
Catch IllegalArgumentException: invalid reading → recover with FlatMap(Eval(<action>), <Pull.Output(_)>)
Step FlatMap(Eval(<action>), <Pull.Output(_)>)
  Step Eval(<action>)
  Action returned -1
Resume with -1 → Output(-1)
Step Output(-1)
Right((-1, Result(()))) → accumulator List(1, -1)
Step Result(())
Left(()) → finish with ((), List(1, -1))
```

Look at the two critical moments in this trace:

1. **`Keep the handler on the tail` (line 12).** When `source` emits `1`, the
   interpreter wraps the remaining tail in `Handle(tl, <_ => Stream.eval(Task.now(-1))>)`—just like
   `FlatMap` keeps its continuation on the tail. That is why the *second* step
   is still protected after `1` has already been delivered to `accumulator List(1)`.
2. **`Catch ... → recover with ...` (line 20).** Stepping the tail resumes the
   `++` continuation, hits `Error(IllegalArgumentException: invalid reading)`,
   and raises it into `Task`. `Handle`'s `.handleErrorWith` intercepts the error
   and steps the recovery stream, emitting `-1` to finish with `List(1, -1)`.

### Why `onComplete` is not enough for resources

`ErrorHandling.Stream` defines `onComplete(cleanup)` as
`handleErrorWith(t => cleanup ++ raiseError(t)) ++ cleanup`. That runs `cleanup`
on normal completion and on failure—**but NOT when a consumer stops early** with
`take(1)`! Because `take(0)` stops pulling, the `++ cleanup` tail is never
stepped (demonstrated in
[errorhandling/Example.worksheet.sc](src/main/scala/errorhandling/Example.worksheet.sc)).
Solving early-termination cleanup requires lexical scopes.

---

## Stage 4: Closing a resource

[Resources.scala](src/main/scala/resources/Resources.scala) tracks every acquired
resource inside a tree of `Scope` objects and threads the active `Scope` through
`step(scope)` and `StepResult` (`Done(scope, r)` / `Out(scope, head, tail)`):

1. **`Stream.resource(acquire)(release)`** expands to
   `Pull.Eval(acquire).flatMap(r => Pull.OpenScope(Pull.Output(r), Some(release(r))))`.
   If a consumer calls `take(0)`, `Eval(acquire)` is never stepped, so the
   resource is never opened.
2. **`OpenScope(source, finalizer)`** registers a child scope under the current
   scope and enters `WithScope(source, subscope.id, parent.id)`.
3. **`WithScope`** keeps the scope open on the tail whenever `source` emits
   (`Out`), and closes it when `source` finishes (`Done`) or fails (`Failure`).
4. **`FlatMapOutput` is now a primitive AST constructor** (instead of being
   implemented with `uncons`). Why? Because `source.step(scope)` returns
   `Out(outScope, hd, tl)` carrying the *child scope* opened by `source`! Stepping
   `f(hd)` inside `outScope` guarantees the resource remains open for the entire
   duration of `flatMap`.
5. **`Stream.take(n)` wraps itself in `.scope`** (`self.take(n).void.scope`),
   creating a child scope around the `take` region so any resources acquired
   inside `take` close *immediately* when `take` hits budget `0`—even before the
   outer root scope finishes.
6. **`fold` creates a root scope (`scope#0`)** and always closes it in
   `attempt.flatMap(...)` whether traversal succeeds or fails. Closing any scope
   is idempotent and closes all open child scopes in **reverse registration
   (LIFO)** order before running its own finalizer.

### Trace resource scopes in action

Run `sbt 'runMain TraceExample 6'` to see both early termination and failure
cleanup. Each `Step [scope#N]` shows which scope is active at that exact step.

#### 6a. Early termination with `take(1)`

```scala
val pipeline =
  Stream.resource(acquire)(release)   // acquires List(10, 20)
    .flatMap(xs => Stream.fromList(xs))
    .take(1)
```

Scope tree created during this run:

```text
scope#0  (root scope created by fold)
  └── scope#1  (opened by take(1)'s .scope wrapper, no finalizer)
        └── scope#2  (opened by Stream.resource, holds `release` finalizer)
```

Real trace from `sbt 'runMain TraceExample 6'`:

```text
Created root scope#0
Step [scope#0] OpenScope(FlatMap(...), None)
Run Task
Opened scope#1 (parent: scope#0)
OpenScope (no finalizer) → enter scope#1 (return to scope#0)
Step [scope#1] WithScope(FlatMap(...), scope#1 → scope#0)
...
          Step [scope#1] Eval(<action>)
Resource event: open
          Action returned List(10, 20)
        Resume with List(10, 20) → OpenScope(Output(List(10, 20)), Some(<finalizer>))
        Step [scope#1] OpenScope(Output(List(10, 20)), Some(<finalizer>))
        Opened scope#2 (parent: scope#1)
        OpenScope (with finalizer) → enter scope#2 (return to scope#1)
        Step [scope#2] WithScope(Output(List(10, 20)), scope#2 → scope#1)
          Step [scope#2] Output(List(10, 20))
        WithScope(scope#2) emitted List(10, 20) → keep scope open on tail
      FlatMapOutput emits List(10, 20) in scope#2 → step inner stream
      Step [scope#2] FlatMap(FlatMap(Output(10), <then fromList(tl)>), <then tl.flatMapOutput(f)>)
      Reassociate → FlatMap(Output(10), <then fromList(tl); then tl.flatMapOutput(f)>)
      Step [scope#2] FlatMap(Output(10), <then fromList(tl); then tl.flatMapOutput(f)>)
        Step [scope#2] Output(10)
      Keep the continuation on the tail
    Uncons returns Right((10, FlatMap(Result(()), <then fromList(tl); then tl.flatMapOutput(f)>))) as a result
...
WithScope(scope#1) emitted 10 → keep scope open on tail
Out(scope#1, 10, WithScope(FlatMap(Result(()), <then tl.take(n - 1); map>), scope#1 → scope#0)) → accumulator List(10)
Step [scope#1] WithScope(FlatMap(Result(()), <then tl.take(n - 1); map>), scope#1 → scope#0)
  Step [scope#1] FlatMap(Result(()), <then tl.take(n - 1); map>)
    Step [scope#1] Result(())
  Resume with () → FlatMap(Result(None), <map>)
  Step [scope#1] FlatMap(Result(None), <map>)
    Step [scope#1] Result(None)
  Resume with None → Result(())
  Step [scope#1] Result(())
WithScope(scope#1) done → close scope#1, return to scope#0
  Closing scope#1 (1 child scope(s))
    Closing scope#2 (0 child scope(s))
Resource event: close
    Closed scope#2
  Closed scope#1
Done(scope#0, ()) → finish with ((), List(10))
Traversal finished → close root scope#0
  Closing scope#0 (1 child scope(s))
    scope#1 already closed (no-op)
  Closed scope#0
```

Notice every guarantee proved by that log:
* `Output(20)` is **never stepped** because `take(1)` hits budget `0` after `10`.
* `FlatMapOutput` steps `Stream.fromList(List(10, 20))` **inside `scope#2`**, so
  the resource stays open while `10` is emitted.
* As soon as `take(1)` finishes, `WithScope(scope#1) done` closes `scope#1`,
  which cascades down to its child `scope#2` and runs `Resource event: close`
  immediately—even before root teardown runs (where `scope#1 already closed (no-op)`
  proves idempotence!).

#### 6b. Failure during consumption

```scala
val failing =
  Stream.resource(acquire)(release)   // acquires 7
    .mapEval(_ => Task.raiseError[Int](new RuntimeException("bad sensor reading")))
```

Real trace:

```text
Created root scope#0
Step [scope#0] FlatMapOutput(FlatMap(Eval(<action>), <resource>), <o => Stream.eval(f(o))>)
  Step [scope#0] FlatMap(Eval(<action>), <resource>)
    Step [scope#0] Eval(<action>)
Run Task
Resource event: open
    Action returned 7
  Resume with 7 → OpenScope(Output(7), Some(<finalizer>))
  Step [scope#0] OpenScope(Output(7), Some(<finalizer>))
  Opened scope#1 (parent: scope#0)
  OpenScope (with finalizer) → enter scope#1 (return to scope#0)
  Step [scope#1] WithScope(Output(7), scope#1 → scope#0)
    Step [scope#1] Output(7)
  WithScope(scope#1) emitted 7 → keep scope open on tail
FlatMapOutput emits 7 in scope#1 → step inner stream
Step [scope#1] FlatMap(FlatMap(Eval(<action>), <Pull.Output(_)>), <then tl.flatMapOutput(f)>)
Reassociate → FlatMap(Eval(<action>), <Pull.Output(_); then tl.flatMapOutput(f)>)
Step [scope#1] FlatMap(Eval(<action>), <Pull.Output(_); then tl.flatMapOutput(f)>)
  Step [scope#1] Eval(<action>)
  Action failed with RuntimeException: bad sensor reading
Traversal failed (RuntimeException: bad sensor reading) → close root scope#0
  Closing scope#0 (1 child scope(s))
    Closing scope#1 (0 child scope(s))
Resource event: close
    Closed scope#1
  Closed scope#0
```

When `Eval` fails inside `scope#1`, the error unwinds to `foldWith`, which closes
root `scope#0` → child `scope#1` → runs `Resource event: close`, and then
re-raises the original `RuntimeException: bad sensor reading`.

### Resource worksheet summary

Open [resources/Example.worksheet.sc](src/main/scala/resources/Example.worksheet.sc)
to compare all four resource scenarios side by side:

| Worksheet case | Result | Recorded events | Why |
| --- | --- | --- | --- |
| `source.take(0)` | `List()` | none | Zero demand → `Eval(acquire)` never runs |
| `source.take(1)` | `List(7)` | `open, close` | Acquired on demand, closed when `take`'s scope exits |
| failed `mapEval` | `Failure(err)` | `open, close` | Root scope teardown closes child scope before rethrowing |
| `source.drain.toList` | `List()` | `open, close` | `drain` still traverses the source while discarding outputs |

---

## Follow a temperature through the pipeline

`ResourcesExample.conversion` composes six small `Pipe`s with `andThen`. Order
matters: trimming before `nonEmpty` drops whitespace-only lines, and filtering
out empty strings before `nonComment` makes `_.charAt(0) != '#'` safe.

| Input line | Stage decision | Output |
| --- | --- | --- |
| `" 32 "` | trim → parse `32.0` → `(5.0/9.0) * (32.0 - 32.0)` | `"0.0"` |
| `""` | dropped by `nonEmpty` | none |
| `"# skip"` | dropped by `nonComment` | none |
| `"bad"` | `toDoubleOption == None` → `Stream()` in `asDouble` | none |
| `"212"` | convert to Celsius | `"100.0"` |
| `"50"` | never pulled because `take(2)` already has 2 outputs | none |

When reading a real file with `ResourcesExample.lines(path)`, consume the lines
*inside* the stream (`flatMap`, `mapEval`, `fold`). Never collect an open
`Source` or `BufferedWriter` into a `List` to use after the stream finishes—the
scope closes those handles as soon as traversal completes.

## Where execution happens

[IO](src/main/scala/iomonad/IO.scala) is an opaque `Free[Par, A]`.
[Free](src/main/scala/iomonad/Free.scala) reifies monadic sequencing into
`Return`, `Suspend`, and `FlatMap` (the same trampoline pattern as `Pull`), then
delegates suspended work to
[Nonblocking.Par](src/main/scala/parallelism/Nonblocking.scala). Two interpreters
work in tandem: the **`Pull` interpreter** decides which element is needed next
and manages scopes/handlers, while the **`IO`/`Task` interpreter** executes the
suspended side effects required to produce it.

See [fs2.md](fs2.md) for how this teaching model compares with production FS2.
