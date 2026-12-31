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

Each example is also a program of its own, so you can open one file, change it
and run it with your editor's Run button or with sbt:

```sh
sbt 'runMain examples.NestedResourcesTrace'
```

The number is the one in the file's comment. Within a stage, they go from simple to
harder.

**Stage 1 and 2: pure pulls and streams**

| # | Program | What to look for |
| --- | --- | --- |
| 1 | [ReassociationTrace](src/main/scala/examples/ReassociationTrace.scala) | Nested `flatMap`s are regrouped before a step |
| 12 | [RightNestedTrace](src/main/scala/examples/RightNestedTrace.scala) | The same program grouped to the right needs no regrouping |
| 13 | [MapTrace](src/main/scala/examples/MapTrace.scala) | `map` changes the result, `mapOutput` changes each output |
| 2 | [FilterTakeTrace](src/main/scala/examples/FilterTakeTrace.scala) | `take` stops before 5 and 6 are asked for |
| 14 | [StreamFlatMapTrace](src/main/scala/examples/StreamFlatMapTrace.scala) | One inner stream finishes before the next begins |
| 15 | [TakeWhileTrace](src/main/scala/examples/TakeWhileTrace.scala) | The rest of the stream is returned as the result |
| 16 | [DropWhileTrace](src/main/scala/examples/DropWhileTrace.scala) | Skips elements, then runs the rest |
| 17 | [RunningTotalTrace](src/main/scala/examples/RunningTotalTrace.scala) | A state is carried from element to element |
| 18 | [SlidingMeanTrace](src/main/scala/examples/SlidingMeanTrace.scala) | A window of two over an infinite source |
| 19 | [UnfoldTrace](src/main/scala/examples/UnfoldTrace.scala) | A stream is built from a state |
| 32 | [CountTallyTrace](src/main/scala/examples/CountTallyTrace.scala) | A starting value comes out before any input is asked for |
| 33 | [PullTakeTrace](src/main/scala/examples/PullTakeTrace.scala) | The result says whether the limit or the end of the source came first |
| 34 | [ExistsTrace](src/main/scala/examples/ExistsTrace.scala) | Read everything, or stop at the first match |

**Stage 2: effects**

| # | Program | What to look for |
| --- | --- | --- |
| 3 | [UnconsReadTrace](src/main/scala/examples/UnconsReadTrace.scala) | Describing an effect and running it are two moments |
| 4 | [InfiniteReadTrace](src/main/scala/examples/InfiniteReadTrace.scala) | An infinite source is read exactly twice |
| 20 | [UnfoldEvalTrace](src/main/scala/examples/UnfoldEvalTrace.scala) | Pages are read one at a time until there are no more |
| 21 | [MapEvalTrace](src/main/scala/examples/MapEvalTrace.scala) | Read 1, save 1, read 2, save 2 |

**Stage 3: errors**

| # | Program | What to look for |
| --- | --- | --- |
| 5 | [ErrorRecoveryTrace](src/main/scala/examples/ErrorRecoveryTrace.scala) | The handler stays on the tail and catches a later error |
| 22 | [FailedActionTrace](src/main/scala/examples/FailedActionTrace.scala) | An effect throws and the handler takes over |
| 23 | [UnhandledErrorTrace](src/main/scala/examples/UnhandledErrorTrace.scala) | Nobody handles the error, so the run fails |
| 24 | [NestedHandlersTrace](src/main/scala/examples/NestedHandlersTrace.scala) | The outer handler gets the error of the inner handler |
| 25 | [OnCompleteTrace](src/main/scala/examples/OnCompleteTrace.scala) | Cleanup runs after success and failure, not after an early stop |
| 35 | [HandlerPositionTrace](src/main/scala/examples/HandlerPositionTrace.scala) | A handler only catches errors from the part before it |

**Stage 4: resources**

| # | Program | What to look for |
| --- | --- | --- |
| 6a | [ResourceEarlyStopTrace](src/main/scala/examples/ResourceEarlyStopTrace.scala) | `take(1)` closes the resource at once |
| 6b | [ResourceFailureTrace](src/main/scala/examples/ResourceFailureTrace.scala) | A failure closes the resource |
| 26 | [NestedResourcesTrace](src/main/scala/examples/NestedResourcesTrace.scala) | The inner resource is closed first |
| 27 | [ConsecutiveResourcesTrace](src/main/scala/examples/ConsecutiveResourcesTrace.scala) | The first is closed before the second is opened |
| 28 | [UnopenedResourceTrace](src/main/scala/examples/UnopenedResourceTrace.scala) | `take(0)` never opens the resource |
| 29 | [FailedAcquireTrace](src/main/scala/examples/FailedAcquireTrace.scala) | A resource that failed to open is not closed |
| 30 | [FailedReleaseTrace](src/main/scala/examples/FailedReleaseTrace.scala) | One failing close does not stop the others |
| 31 | [RecoveredResourceTrace](src/main/scala/examples/RecoveredResourceTrace.scala) | What `.scope` changes when a handler recovers |
| 36 | [FailedWorkAndReleaseTrace](src/main/scala/examples/FailedWorkAndReleaseTrace.scala) | The error of the close hides the error of the work |
| 37 | [LateFailureTrace](src/main/scala/examples/LateFailureTrace.scala) | Values that already came out are kept when a handler recovers |

**Stage 4: file programs**

| # | Program | What to look for |
| --- | --- | --- |
| 7 | [ReadLinesTrace](src/main/scala/examples/ReadLinesTrace.scala) | One file is read line by line |
| 8 | [ConversionTrace](src/main/scala/examples/ConversionTrace.scala) | The conversion pipe on its own, without files |
| 9 | [ConvertFileTrace](src/main/scala/examples/ConvertFileTrace.scala) | A reader and a writer are open together |
| 10 | [ConvertAllTrace](src/main/scala/examples/ConvertAllTrace.scala) | One writer for all input files |
| 11 | [ConvertMultisinkTrace](src/main/scala/examples/ConvertMultisinkTrace.scala) | A new writer for each input file |

Examples 7 to 11 trace the file programs in
[Resources.scala](src/main/scala/resources/Resources.scala). The files they read and write stay in `target/trace-examples/`,
so you can open them. Only examples 1 to 6 are part of the `TraceExample` tour.

Some traces are long. To follow only the resources, filter them:

```sh
sbt 'runMain examples.ConvertAllTrace' | grep -E 'Opened|Closed'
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

`PullTrace.show` inspects only already-built AST nodes. It never calls a
continuation or runs an effect, so turning tracing on never changes program
behavior.

### How to read the labels

A `FlatMap` holds a function that runs later. The trace prints what that function
does in `<...>`:

| In the trace | Meaning |
| --- | --- |
| `<then Pull.Output(4)>` | Written with `>>`: run `Pull.Output(4)` next |
| `<n => Pull.Output(n)>` | Your own function, when it fits on one short line |
| `<take>`, `<filter>`, `<count.go>` | A longer function, named after the method it is in |
| `<take; map>` | Two continuations joined by a `Reassociate` step: `take` first, then `map` |
| `<action>`, `<finalizer>` | An effect that has not run yet |
| `<continue>`, `<handler>` | A function without a label |

For example, this line reads as "`take` asks `filter`, which asks a source that
emits 1 and then the rest of the list":

```text
FlatMap(Uncons(FlatMap(Uncons(FlatMap(Output(1), <then fromList(tl)>)), <filter>)), <take; map>)
```

Labels show code, not values: `<then tl.take(n - 1)>` doesn't say what `n` is.
A small macro in [LabelledFunction.scala](src/main/scala/tracing/LabelledFunction.scala)
saves them while compiling. A function stored in a `val` first, or passed to
`Stream.flatMap`, has no label unless you add one:

```scala
import tracing.LabelledFunction

stream.flatMap(LabelledFunction.labelled(n => Stream(n, n)))
```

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
