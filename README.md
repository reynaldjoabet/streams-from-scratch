# Streams from Scratch

How many reads does it take to get two even numbers? From a source that starts
at 1 and counts up, the answer is four. The consumer asks for two outputs,
the filter skips 1 and 3, and the producer stops after 4 without ever touching
5 or 6. This project builds that entire pull-based streaming engine from first
principles in Scala 3—progressing from pure pulls to lazy `IO` effects,
structured error recovery, and lexical resource scopes.

## Mental model: demand flows up, values flow down

A `Pull` is a small AST (data structure) describing a computation rather than
running it eagerly. Nothing happens until a consumer (`fold`, `toList`, or
`run`) repeatedly asks the interpreter for the **next single step**:

```text
  Consumer (fold / toList)
        │  ▲
 demand │  │  Right((head, tail))  or  Left(result)
 (step) │  │
        ▼  │
   take(2) ──► stops as soon as budget hits 0 (no extra pull)
        │  ▲
        ▼  │
   filter  ──► drops odd values internally; forwards even values
        │  ▲
        ▼  │
   Source  ──► produces one value (or runs one IO/Task) per request
```

Because control flow is reified as data (`Output`, `FlatMap`, `Eval`, `Uncons`,
`Handle`, `OpenScope`, `WithScope`), the interpreter can inspect every node,
keep continuations and error handlers attached to the remaining tail, stop
infinite sources immediately, and guarantee resource cleanup on early exit or
failure.

## Run the walkthrough

Use a JDK and an `sbt` launcher from the repository root. The build pins
[Scala](build.sbt) and [sbt](project/build.properties).

```sh
sbt 'runMain Main'
```

[Main.scala](src/main/scala/Main.scala) runs all four stages and checks each
result with assertions. Its four output lines are:

```text
Pure outputs = List(2, 4)
Effectful outputs = List(10, 20, 30)
Recovered outputs = List(1, -1)
Celsius sum = 100.0 (open, close)
```

1. **Demand (`SimplePulls`).** Filtering before `take(2)` yields `2` and `4`.
   The consumer pulls only four elements from `Stream(1, 2, 3, 4, 5, 6)`.
2. **Lazy effects (`EffectfulPulls`).** A mutable counter stands in for a read.
   Constructing the stream program leaves the counter at `0`. Running it reads
   three times, multiplies each reading by `10`, and stops an infinite `.repeat`
   stream cleanly.
3. **Recovery (`ErrorHandling`).** A source emits `1` and then fails. Its
   handler stays attached to the tail, catches the failure, and emits `-1`,
   preserving the already-emitted `1`.
4. **Resource lifetime (`Resources`).** A simulated file logs `open` and `close`.
   The pipeline skips blanks, comments, and malformed lines, converts `32°F` and
   `212°F` to `0.0°C` and `100.0°C`, stops before `50°F` via `take(2)`, and
   still closes the resource deterministically.

## Watch the interpreter work with live traces

Run the full 6-part traced tour—or pass a number (`1`–`6`) to inspect a single
scenario in isolation:

```sh
sbt 'runMain TraceExample'      # run all 6 traced scenarios
sbt 'runMain TraceExample 2'    # demand-driven filter + take
sbt 'runMain TraceExample 5'    # error propagation & Handle recovery
sbt 'runMain TraceExample 6'    # resource scopes on take(1) and failure
```

| # | Scenario in [TraceExample.scala](src/main/scala/TraceExample.scala) | What the trace proves | Walkthrough |
| --- | --- | --- | --- |
| 1 | `Output(2) >> Output(4) >> Result("done")` | `FlatMap` reassociation, tail continuations, and output vs. result separation | [simple.md](simple.md#read-the-trace) |
| 2 | `Stream(1..6).filter(_ % 2 == 0).take(2)` | Pull-based backpressure: `1` & `3` are skipped; `5` & `6` are never stepped | [simple.md](simple.md#watch-demand-stop-early) |
| 3 | `Pull.Eval(read).flatMap(Output)` + `uncons` | Build-time AST assembly vs. run-time `IO` execution across an `Uncons` boundary | [effectful.md](effectful.md#watch-uncons-inspect-a-read) |
| 4 | `Stream.eval(read).repeat.map(_ * 10).take(2)` | Interleaved demand on an infinite `IO` source; zero extra reads after budget hits `0` | [effectful.md](effectful.md#trace-an-infinite-io-stream) |
| 5 | `(eval(1) ++ raiseError).handleErrorWith(...)` | `Handle` re-attaching itself to the tail after emitting `1`, then catching the error | [effectful.md](effectful.md#trace-mid-stream-error-recovery) |
| 6 | `Stream.resource` with `take(1)` and with failure | Lexical `scope#0 → scope#1 → scope#2` lifecycle and guaranteed LIFO finalizers | [effectful.md](effectful.md#trace-resource-scopes-in-action) |

### Tracing your own pulls and streams

Ordinary `step`, `fold`, and `toList` runs are completely silent (`PullTrace.silent`).
Tracing is available in **all four stages** via [PullTrace.scala](src/main/scala/tracing/PullTrace.scala):

```scala
import tracing.PullTrace

// Trace a Stream directly:
stream.toListWith(PullTrace.console)
stream.foldWith(PullTrace.console)(0)(_ + _)

// Or inspect a single Pull step (or capture lines into your own sink):
val lines = scala.collection.mutable.ListBuffer.empty[String]
pull.stepWith(PullTrace(lines += _))
```

`PullTrace.show` inspects only already-built AST nodes—it prints `<continue>`,
`<action>`, `<handler>`, and `<finalizer>` without ever invoking continuations
or triggering side effects, so turning tracing on never changes program behavior.

## Read the code in four stages

Each stage defines its own `Pull` and `Stream` inside its own object. Keep
imports from different stages in separate `locally:` scopes (as in `Main.scala`).

| Stage & question | Guide | Implementation | Interactive worksheet |
| --- | --- | --- | --- |
| 1. How does a consumer pull the next value? | [simple.md](simple.md) | [SimplePulls.scala](src/main/scala/simple/SimplePulls.scala) | [simple/Example.worksheet.sc](src/main/scala/simple/Example.worksheet.sc) |
| 2. When does an effectful read happen? | [effectful.md](effectful.md) | [EffectfulPulls.scala](src/main/scala/effectful/EffectfulPulls.scala) | [effectful/Example.worksheet.sc](src/main/scala/effectful/Example.worksheet.sc), [Example2.worksheet.sc](src/main/scala/effectful/Example2.worksheet.sc) |
| 3. How does a stream recover from failure? | [effectful.md#recovering-from-a-failure](effectful.md#recovering-from-a-failure) | [ErrorHandling.scala](src/main/scala/errorhandling/ErrorHandling.scala) | [errorhandling/Example.worksheet.sc](src/main/scala/errorhandling/Example.worksheet.sc) |
| 4. Who closes a partially consumed resource? | [effectful.md#closing-a-resource](effectful.md#closing-a-resource) | [Resources.scala](src/main/scala/resources/Resources.scala) | [resources/Example.worksheet.sc](src/main/scala/resources/Example.worksheet.sc) |

See [fs2.md](fs2.md) for how these local primitives map onto real FS2
terminology. This is a teaching codebase with zero external dependencies (no FS2
or Cats Effect) and no concurrency/cancellation protocol.

Explore [flatMap associativity and stack safety](flatmap.md) with two to six
nested binds, a trace exercise, and an infinite producer.

## Experiment

* Open any `.worksheet.sc` file in Metals/VS Code to evaluate expressions live.
* Modify a pipeline in [Main.scala](src/main/scala/Main.scala) or
  [TraceExample.scala](src/main/scala/TraceExample.scala), predict the trace
  before running, and compare your prediction against `sbt 'runMain TraceExample'`.
* Run `sbt 'runMain TraversalExample'` for a side-by-side contrast with
  applicative `Traverse`: traversing `List(1, 2, 3)` with an even check gives
  `None` (all-or-nothing), whereas a stream filter simply skips odd values and
  keeps going.
