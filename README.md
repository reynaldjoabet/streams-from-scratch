# Streams from Scratch

How many reads does it take to get two even numbers? From a source that starts
at 1 and counts up, the answer is four. The consumer asks for two outputs,
the filter skips 1 and 3, and the producer can stop after 4. This project
builds the machinery behind that interaction in Scala 3.

## Run the walkthrough

Use a JDK and an sbt launcher from the repository root. The build pins
[Scala](build.sbt) and [sbt](project/build.properties). The walkthrough was
tested with JDK 25. The first build downloads the compiler and build tools.

```sh
sbt 'runMain Main'
```

[Main.scala](src/main/scala/Main.scala) checks each result with assertions.
The four application lines should be

```text
Pure outputs = List(2, 4)
Effectful outputs = List(10, 20, 30)
Recovered outputs = List(1, -1)
Celsius sum = 100.0 (open, close)
```

1. **Demand.** Filtering before `take(2)` gives 2 and 4. Swap the operations
   and only 2 survives. The example starts with a finite collection, so
   the saving is in how much of the stream gets processed.
2. **Effects.** A counter stands in for a read. Constructing the program
   leaves the counter at zero. Running it reads three times, multiplies
   each reading by ten and stops an otherwise endless stream.
3. **Recovery.** A source emits 1 and then fails. Its handler checks the
   exception and supplies -1. The first output remains in the list.
4. **Lifetime.** A simulated input records when it opens and closes. The
   converter skips blanks, comments and malformed readings. It converts
   32°F and 212°F to 0°C and 100°C, then stops before 50°F. The final
   assertion checks both the sum and the cleanup events.

## Watch the interpreter work

Run a smaller example with the intermediate case classes visible.

```sh
sbt 'runMain TraceExample'
```

[TraceExample.scala](src/main/scala/TraceExample.scala) first adds two outputs
and then inspects a single IO read. Before running it, predict which value
reaches the second accumulator, 7 or 70. Follow the indented source steps
to see where that decision happens.

Start with [the pure trace](simple.md#read-the-trace), then follow
[the effectful trace](effectful.md#watch-uncons-inspect-a-read).
Ordinary runs stay quiet. To trace your own pull, use
`pull.stepWith(PullTrace.console)` for one observation or
`pull.foldWith(PullTrace.console)(0)(_ + _)` for a sum of finite numeric
outputs. Import `tracing.PullTrace` first. For a stream, call `toPull`
to reach these methods. Tracing is available in the simple and effectful stages.

## Read the code in four passes

Each stage defines its own `Pull` and `Stream`. Keep imports from different
stages in separate scopes, as in `Main`. A type from one stage cannot be
passed directly to the next.

| Question | Guide | Implementation |
| --- | --- | --- |
| How does a consumer get the next value? | [Outputs, results and tails](simple.md) | [SimplePulls](src/main/scala/simple/SimplePulls.scala) |
| When does a read happen? | [Effects and execution](effectful.md) | [EffectfulPulls](src/main/scala/effectful/EffectfulPulls.scala) |
| What happens after a failure? | [Recovery](effectful.md#recovering-from-a-failure) | [ErrorHandling](src/main/scala/errorhandling/ErrorHandling.scala) |
| Who closes a partially consumed input? | [Scopes](effectful.md#closing-a-resource) | [Resources](src/main/scala/resources/Resources.scala) |

The [FS2 notes](fs2.md) explain the shared vocabulary. All examples here use
local implementations. This is a teaching project with no FS2 or Cats Effect
dependency and no cancellation protocol.

## Experiment

Open the linked `.worksheet.sc` files in a Scala worksheet editor with the
project loaded. Evaluate each file separately. The assertions check the
results even when the editor displays only `()`. For a terminal-only workflow,
change a value in `Main` and rerun the command above. Update the corresponding
assertion after predicting the new result.

Use `sbt ';clean;test'` for a fresh build. There are no test suites in this
repository. That command alone does not run the walkthrough or worksheets.

For a separate exercise in combining effects, run `sbt 'runMain TraversalExample'`.
Traversing `List(1, 2, 3)` with an even-number check produces `None` because
the entire list must pass. Sequencing three successful options gives
`Some(List(1, 2, 3))`. Compare that all-or-nothing result with the first
stream example, where each rejected value simply disappears.
