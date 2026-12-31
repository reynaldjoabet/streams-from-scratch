# Reading FS2 terminology alongside this project

This is a vocabulary guide for readers coming from FS2. Every example in this
repository uses the local Scala 3 implementations; there is no FS2 or Cats
Effect dependency.

## What does it mean to reify a stream?

In an ordinary loop, the JVM call stack implicitly tracks "what happens next."
A `Pull` makes that control flow explicit as algebraic data:

* `FlatMap(source, f)` stores a source and the continuation to run after it finishes.
* `Handle(source, handler)` stores a source and an error handler to keep attached
  to every remaining tail.
* `OpenScope` / `WithScope` store lexical scope boundaries directly in the AST.

Representing control flow as inspectable data is called **reification**. Because
the interpreter sees those nodes as values, it can right-associate nested
`FlatMap`s, pause after a single output, stop pulling an infinite stream at
`take(0)`, trace every step via [PullTrace](src/main/scala/tracing/PullTrace.scala),
and guarantee resource cleanup when scopes unwind.

## Concatenation and demand

```scala
import simple.SimplePulls.Stream

val letters = Stream('a', 'b') ++ Stream('x', 'y')
assert(letters.toList == List('a', 'b', 'x', 'y'))
assert(letters.take(3).toList == List('a', 'b', 'x'))
```

The left stream supplies `'a'` and `'b'`. Only after it finishes does `++` step
the right stream, and `take(3)` stops after pulling `'x'` without ever stepping
`'y'`. Concatenation is strictly sequential—if the left stream is infinite, the
right stream never runs.

## Translate familiar FS2 operations

| FS2 expression or idea | Closest local operation | Detail to watch |
| --- | --- | --- |
| `Stream[F, O]` | `EffectfulPulls.Stream[F, O]` (and Stages 3–4) | Opaque alias for `Pull[F, O, Unit]` |
| `Pull[F, O, R]` | `Pull[F, O, R]` across Stages 2–4 | `Output(o)` emits one element at a time (FS2 emits `Chunk[O]`) |
| `Stream.eval(fa)` | `Stream.eval(fa)` | Expands to `Pull.Eval(fa).flatMap(Pull.Output(_))` |
| `evalMap` | `mapEval` | Maps each element to an effect `O => F[O2]` |
| `flatMap` (scope-preserving) | `Pull.FlatMapOutput` (Stage 4) | Promoted to a primitive AST node in `Resources` so outer resource scopes stay alive while inner streams run |
| `compile.toList` | `toList` (or `toListWith(trace)`) | Stage 2's pure `Stream[Nothing1, O]` returns `List[O]` directly |
| `compile.drain` | `run` (or `runWith(trace)`) | Local `.drain` returns `Stream[F, Nothing]` (still a stream, not an effect) |
| `Stream.bracket(acquire)(release)` | `Resources.Stream.resource(acquire)(release)` | Registers `release` as a child `Scope` finalizer |
| `Stream.scope` | `Resources.Stream#scope` | Opens a child `OpenScope(..., None)` (used by `take(n)` to close early) |

## Limits of this teaching model

* **Element-by-element stepping:** FS2 operates on `Chunk[O]` batches to amortize
  interpreter overhead; this repo emits one element per `Output(o)` so traces
  stay small and easy to read.
* **No concurrency or cancellation protocol:** The local `IO` and `Task` have a
  small trampoline + thread-pool runtime. Resource scopes guarantee cleanup on
  normal completion, early `take(n)`, and failures captured inside `Task`, but do
  not model fiber interruption or concurrent `merge` / `parEvalMap`.

Return to [the pure pull guide](simple.md) or [the effectful, error-handling,
and resource guide](effectful.md), or run `sbt 'runMain TraceExample'` to see
every stage in action.
