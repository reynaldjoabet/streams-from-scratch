# Why flatMap associativity matters for stack safety

How much work must the interpreter do before it can emit **1**?

Both programs below emit 1, 2, 3 in that order. The first stores two
`FlatMap` nodes above `Output(1)`. The second stores one node and a
function that builds the rest on demand.

```scala
import simple.SimplePulls.Pull

val left = (Pull.Output(1) >> Pull.Output(2)) >> Pull.Output(3)
val right = Pull.Output(1) >> (Pull.Output(2) >> Pull.Output(3))
assert(left.toList == List(1, 2, 3))
assert(right.toList == left.toList)
```

Run `sbt 'runMain TraceExample 1'` to watch the interpreter perform the
same rewrite with two outputs and a final string result. The Scala
examples below can each be evaluated independently in a project worksheet.

## The law

For a computation `m` and compatible functions `f` and `g`, these expressions
describe the same computation under the monad associativity law.

```text
(m.flatMap(f)).flatMap(g)
m.flatMap(x => f(x).flatMap(g))
```

## One law across five Scala types

Read `m.flatMap(f).flatMap(g)` as two calls. The first produces an
intermediate computation, and the second applies `g` to the values it
provides. In `m.flatMap(x => f(x).flatMap(g))`, each `x` gets its own
`f(x).flatMap(g)`. For `m: M[A]`, `f: A => M[B]` and `g: B => M[C]`,
both expressions produce an `M[C]`.

Use pure collection functions here. The two groupings can change when
functions run and even how often a set calls them.

### List preserves order and duplicates

```scala
val m = List(1, 2)
def f(x: Int) = List(x, x + 1)
def g(y: Int) = List(y * 10)

val left = m.flatMap(f).flatMap(g)
val right = m.flatMap(x => f(x).flatMap(g))
assert(m.flatMap(f) == List(1, 2, 2, 3))
assert(left == List(10, 20, 20, 30))
assert(right == left)
```

On the left, `f` expands both inputs before `g` runs. On the right,
the first branch produces `List(10, 20)` and the second produces
`List(20, 30)`. Concatenation keeps both copies of 20.

### Set merges equal values

```scala
val m = Set(1, 2)
def f(x: Int) = Set(x, x + 1)
def g(y: Int) = Set(y * 10)

val left = m.flatMap(f).flatMap(g)
val right = m.flatMap(x => f(x).flatMap(g))
assert(m.flatMap(f) == Set(1, 2, 3))
assert(left == Set(10, 20, 30))
assert(right == left)
```

The left side merges the two copies of 2 before calling `g`, so `g(2)`
runs once. The right side calls `g(2)` in both branches and merges the
two copies of 20 afterward. Set equality compares membership. A side
effect such as printing inside `g` would expose the different call counts.

### Option stops at the first missing value

```scala
def f(s: String) = s.toIntOption
def g(n: Int) = Option.when(n != 0)(100 / n)

def check(m: Option[String], expected: Option[Int]): Unit =
  val left = m.flatMap(f).flatMap(g)
  val right = m.flatMap(x => f(x).flatMap(g))
  assert(left == expected && right == left)

check(Some("4"), Some(25))
check(Some("oops"), None)
check(Some("0"), None)
check(None, None)
```

For `"oops"`, parsing returns `None` and skips division. For `"0"`,
parsing succeeds, then `Option.when` skips the division by zero.
An empty input skips both functions.

### Either preserves the reason for failure

```scala
def f(s: String) = s.toIntOption.toRight("invalid number")
def g(n: Int): Either[String, Int] =
  if n == 0 then Left("division by zero") else Right(100 / n)

def check(m: Either[String, String], expected: Either[String, Int]): Unit =
  val left = m.flatMap(f).flatMap(g)
  val right = m.flatMap(x => f(x).flatMap(g))
  assert(left == expected && right == left)

check(Right("4"), Right(25))
check(Right("oops"), Left("invalid number"))
check(Right("0"), Left("division by zero"))
check(Left("missing input"), Left("missing input"))
```

`flatMap` passes each `Right` value onward. The first `Left` ends the
chain in either grouping. In the pull interpreter, `Left(result)` has a
different meaning because `step` uses it to signal normal completion.

### IO sequences suspended actions

Use the project's [IO](src/main/scala/iomonad/IO.scala). Each run records
its own events so we can compare the order and the returned value.

```scala
import iomonad.IO
import iomonad.IO.monad.*
import java.util.concurrent.Executors
import scala.collection.mutable.ListBuffer

val pool = Executors.newSingleThreadExecutor()
try
  def run(groupLeft: Boolean): (Int, List[String]) =
    val events = ListBuffer.empty[String]
    val m = IO {
      events += "read"
      2
    }
    def f(x: Int) = IO {
      events += "add 1"
      x + 1
    }
    def g(y: Int) = IO {
      events += "multiply by 10"
      y * 10
    }

    val program =
      if groupLeft then m.flatMap(f).flatMap(g)
      else m.flatMap(x => f(x).flatMap(g))
    assert(events.isEmpty)
    val result = program.unsafeRunSync(pool)
    (result, events.toList)

  val left = run(true)
  val right = run(false)
  assert(left == (30, List("read", "add 1", "multiply by 10")))
  assert(right == left)
finally pool.shutdown()
```

Both program descriptions leave the event log empty until execution.
Each run reads 2, adds 1 and multiplies 3 by 10. Keeping the event
writes inside `IO` makes their order part of the program being compared.

## How Pull uses the law

In either grouping, finish `m`, pass its result to `f`, then pass the
result of `f` to `g`. Each stage can also emit outputs along the way.
Equivalence concerns the outputs and final result. Comparing the two
case-class trees with Scala's `==` would also compare their structure
and stored function objects.

Here is an example where the functions use the previous result.

```scala
import simple.SimplePulls.Pull

val m = Pull.Output(10) >> Pull.Result(2)
def f(x: Int) = Pull.Output(x + 1) >> Pull.Result(x * 3)
def g(y: Int) = Pull.Output(y + 1) >> Pull.Result(y * 2)

val left = m.flatMap(f).flatMap(g)
val right = m.flatMap(x => f(x).flatMap(g))
assert(left.toList == List(10, 3, 7))
assert(left.fold(0)(_ + _) == (12, 20))
assert(right.toList == left.toList)
assert(right.fold(0)(_ + _) == left.fold(0)(_ + _))
```

| Stage | Input | Output sent to the fold | Result sent onward |
| --- | --- | --- | --- |
| `m` | — | 10 | 2 |
| `f` | 2 | 3 | 6 |
| `g` | 6 | 7 | 12 |

The fold returns `(12, 20)` because the final result is 12 and the
outputs sum to 20. This chapter uses `Pull.flatMap` throughout.
`Stream.flatMap` operates on each output.

## From two to six nested flatMaps

In [SimplePulls.scala](src/main/scala/simple/SimplePulls.scala),
`p.flatMap(f)` constructs `FlatMap(p, f)`. Storing a computation as data
is called **reification**. It lets the interpreter inspect the source
and reorganize pending work before running a continuation.

Use `p = Output(1)` and let `f2` through `f7` be functions such as
`(_: Unit) => Pull.Output(2)`. Each `Output` returns `()`, so each
function can ignore its argument. With two binds, the trees look like this.

```text
Left grouping                       Right grouping

FlatMap                             FlatMap
├── source = FlatMap                ├── source = Output(1)
│   ├── source = Output(1)          └── continue = x => f2(x).flatMap(f3)
│   └── continue = f2
└── continue = f3
```

The interpreter must work through two `FlatMap` nodes to reach `Output(1)`
in the left grouping.

### What happens as the chain grows?

Add `.flatMap(f4)` to the left side. The whole previous tree becomes the
`source` of a new `FlatMap`. Read the tree from the top down, following
each `source` branch until you reach the first output.

**3 nested binds** — `p.flatMap(f2).flatMap(f3).flatMap(f4)`

```text
FlatMap
├── source = FlatMap
│   ├── source = FlatMap
│   │   ├── source = Output(1)
│   │   └── continue = f2
│   └── continue = f3
└── continue = f4
```

**4 nested binds** — `p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5)`

```text
FlatMap
├── source = FlatMap
│   ├── source = FlatMap
│   │   ├── source = FlatMap
│   │   │   ├── source = Output(1)
│   │   │   └── continue = f2
│   │   └── continue = f3
│   └── continue = f4
└── continue = f5
```

**5 nested binds** — `p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5).flatMap(f6)`

```text
FlatMap
├── source = FlatMap
│   ├── source = FlatMap
│   │   ├── source = FlatMap
│   │   │   ├── source = FlatMap
│   │   │   │   ├── source = Output(1)
│   │   │   │   └── continue = f2
│   │   │   └── continue = f3
│   │   └── continue = f4
│   └── continue = f5
└── continue = f6
```

**6 nested binds** — `p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5).flatMap(f6).flatMap(f7)`

```text
FlatMap
├── source = FlatMap
│   ├── source = FlatMap
│   │   ├── source = FlatMap
│   │   │   ├── source = FlatMap
│   │   │   │   ├── source = FlatMap
│   │   │   │   │   ├── source = Output(1)
│   │   │   │   │   └── continue = f2
│   │   │   │   └── continue = f3
│   │   │   └── continue = f4
│   │   └── continue = f5
│   └── continue = f6
└── continue = f7
```

Why does `f7` sit at the top even though it runs last? It was the last
function attached, so its source is the entire computation that produces
1 through 6. The interpreter must finish that source before invoking `f7`.

For 100 left-associated binds, `Output(1)` sits 100 source links deep.
The interpreter uses 99 reassociations to expose it under a single
`FlatMap`. In the right grouping, the first source is already `Output(1)`.
The remaining binds sit inside the continuation until the source finishes.

### Compare both groupings in Scala

The next block shows all five pairs. Each row adds one bind, so six binds
produce seven outputs. Each function receives the preceding `Unit` result.

```scala
import simple.SimplePulls.Pull

val p = Pull.Output(1)
val f2 = (_: Unit) => Pull.Output(2)
val f3 = (_: Unit) => Pull.Output(3)
val f4 = (_: Unit) => Pull.Output(4)
val f5 = (_: Unit) => Pull.Output(5)
val f6 = (_: Unit) => Pull.Output(6)
val f7 = (_: Unit) => Pull.Output(7)

// 2 nested flatMaps
val left2 = p.flatMap(f2).flatMap(f3)
val right2 = p.flatMap(a => f2(a).flatMap(f3))
assert(left2.toList == (1 to 3).toList)
assert(right2.toList == left2.toList)

// 3 nested flatMaps
val left3 = p.flatMap(f2).flatMap(f3).flatMap(f4)
val right3 = p.flatMap(a => f2(a).flatMap(b => f3(b).flatMap(f4)))
assert(left3.toList == (1 to 4).toList)
assert(right3.toList == left3.toList)

// 4 nested flatMaps
val left4 = p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5)
val right4 = p.flatMap(a => f2(a).flatMap(b => f3(b).flatMap(c => f4(c).flatMap(f5))))
assert(left4.toList == (1 to 5).toList)
assert(right4.toList == left4.toList)

// 5 nested flatMaps
val left5 = p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5).flatMap(f6)
val right5 = p.flatMap(a => f2(a).flatMap(b => f3(b).flatMap(c => f4(c).flatMap(d => f5(d).flatMap(f6)))))
assert(left5.toList == (1 to 6).toList)
assert(right5.toList == left5.toList)

// 6 nested flatMaps
val left6 = p.flatMap(f2).flatMap(f3).flatMap(f4).flatMap(f5).flatMap(f6).flatMap(f7)
val right6 = p.flatMap(a => f2(a).flatMap(b => f3(b).flatMap(c => f4(c).flatMap(d => f5(d).flatMap(e => f6(e).flatMap(f7))))))
assert(left6.toList == (1 to 7).toList)
assert(right6.toList == left6.toList)
```

| Binds | Left source depth | Right source depth | Rewrites before the first left output |
| ---: | ---: | ---: | ---: |
| 2 | 2 | 1 | 1 |
| 3 | 3 | 1 | 2 |
| 4 | 4 | 1 | 3 |
| 5 | 5 | 1 | 4 |
| 6 | 6 | 1 | 5 |
| 100000 | 100000 | 1 | 99999 |

The last row counts the rewrites required by the algorithm. Completing
that many recursive calls depends on the interpreter and JVM stack size.

## Where the call stack grows

Imagine implementing the `FlatMap` branch by always stepping the source
first. This is a hypothetical interpreter fragment.

```text
case FlatMap(source, f) =>
  source.step match
    case Left(r)           => f(r).step
    case Right((head, tl)) => Right((head, tl.flatMap(f)))
```

The caller must wait for `source.step` to return. It still needs to
choose a branch and either apply `f` or attach it to the tail. With
three left-nested binds, all four frames below are live at once.

```text
Top of stack
  step(Output(1))                about to return Right((1, done))
  step(FlatMap(..., f2))         waiting to attach f2
  step(FlatMap(..., f3))         waiting to attach f3
  step(FlatMap(..., f4))         waiting to attach f4
  fold                           waiting for the first observation
Bottom of stack
```

As the calls return, each frame adds its function to the remaining
tail. With `n` left-nested binds, this descent takes O(n) stack space.
For the right-grouped examples, the source is already `Output(1)`.
The remaining work sits in a closure on the heap.

## Watch six binds become one visible bind

### Where does `s2` come from?

The interpreter matches the outer `FlatMap` first, then inspects its
`source`. Here is the nested case from
[EffectfulPulls.stepWith](src/main/scala/effectful/EffectfulPulls.scala#L80).
[SimplePulls.stepWith](src/main/scala/simple/SimplePulls.scala#L54) uses
the same variable names.

```text
case FlatMap(source, f) => source match
  // Right-associate nested FlatMaps before inspecting `s2`.
  case FlatMap(s2, g) =>
    val next = s2.flatMap(x => g(x).flatMap(f))
    trace.log(s"Reassociate → ${trace.show(next)}")
    next.stepWith(trace)
```

Take `p.flatMap(f2).flatMap(f3)`, where `p = Pull.Output(1)`. The two
patterns bind different parts of the same tree.

```text
FlatMap
├── source = FlatMap
│   ├── s2 = Output(1)
│   └── g  = f2
└── f = f3
```

The outer pattern binds `source` to `FlatMap(Output(1), f2)` and `f` to
`f3`. The inner pattern takes that same `source` apart. It names its
source `s2` and its continuation `g`. Read `s2` as “the source of the
source”. The 2 refers to the second level of matching. The first output
is still 1.

The law above calls the first function `f` and the second `g`. The code
names them in the order it encounters them from the outside in, so
`g` runs first and `f` runs second. Substituting the bindings gives the following expression for `next`.

```text
val next = s2.flatMap(x => g(x).flatMap(f))
         = Output(1).flatMap(x => f2(x).flatMap(f3))
```

Here `x` is the final result of `Output(1)`, which is `()`. The
interpreter emits 1 first, then passes `()` to the continuation when
the consumer requests the next step.

### Why match a nested FlatMap before calling source.step?

Calling `source.step` directly works for this example. To see the cost,
follow the **tail** returned with the first output. Use the pure
interpreter here so we can read each observation directly. The effectful
version wraps the observation in `F`.

Start with `FlatMap(FlatMap(Output(1), g), f)`, where `g` produces
`Output(2)` and `f` produces `Output(3)`. In the hypothetical interpreter
above, the outer call waits for the inner `FlatMap`, which waits for
`Output(1)`. Now read the returns from the innermost call outward.

| Call returning | Observation returned to its caller |
| --- | --- |
| `Output(1).step` | `Right((1, Pull.done))` |
| Inner bind attaches `g` | `Right((1, Pull.done.flatMap(g)))` |
| Outer bind attaches `f` | `Right((1, Pull.done.flatMap(g).flatMap(f)))` |

Each caller forwards the same 1. Neither function has run yet.
Since `Pull.done` is `Result(())`, compare the starting tree with the
tail the consumer receives.

```text
Start   FlatMap(FlatMap(Output(1),  g), f)
Tail    FlatMap(FlatMap(Result(()), g), f)
```

Both layers are still there. On the next request, the interpreter must
descend through both again to discover that `Result(())` is ready to
resume `g`. Then it can emit 2 and attach `f` to the new tail.

Now try the actual rewrite. The pattern `FlatMap(FlatMap(s2, g), f)`
gives the interpreter both functions and their order. It can save
`x => g(x).flatMap(f)` as one continuation before stepping `s2`.
Call that function `k` for a moment.

```text
Start after reassociation   FlatMap(Output(1),  k)
Tail after emitting 1       FlatMap(Result(()), k)
Next request                k(()) = g(()).flatMap(f)
                                  = FlatMap(Output(2), f)
```

The consumer still receives 1, 2 and 3. The second request now reaches
`Result(())` through one source link. Calling `k(())` builds the next
bind and leaves `f` suspended until `Output(2)` finishes.

**Why only this pattern?** The law needs two consecutive binds. If
`source` is `Result(r)`, the interpreter already has the argument for
`f`. If it is `Output(o)`, the interpreter can emit `o` and keep `f`
on the tail. In the effectful version, `Eval` must obtain a result from
an action and `Uncons` must obtain an observation. The `case other`
branch steps these sources and uses their answer to decide what to do.

### How much work does direct stepping repeat?

For the six-bind example, each continuation emits exactly one value.
Count only how often the hypothetical interpreter attaches a pending
function to a tail as a `Right` observation travels back up the stack.

| Output | Functions attached on the way back | Count |
| --- | --- | ---: |
| 1 | `f2`, `f3`, `f4`, `f5`, `f6`, `f7` | 6 |
| 2 | `f3`, `f4`, `f5`, `f6`, `f7` | 5 |
| 3 | `f4`, `f5`, `f6`, `f7` | 4 |
| 4 | `f5`, `f6`, `f7` | 3 |
| 5 | `f6`, `f7` | 2 |
| 6 | `f7` | 1 |
| 7 | none | 0 |

That makes 21 attachments for seven outputs. With `n` binds the sum is
`n(n + 1) / 2`, or O(n²) work for this family of chains. At 100,000
binds that would mean 5,000,050,000 attachments if the stack held up.

Reassociation spends five rewrites before the first output in this
example. Each of the first six outputs then carries one pending function.
That makes the work linear for this chain with tracing disabled. Stack
usage depends separately on how the interpreter executes the rewrites,
as the bytecode discussion below explains.

### Apply the same match to six binds

For `left6`, the outer pattern binds `source = left5` and `f = f7`.
Matching `left5` gives `s2 = left4` and `g = f6`. That makes the first
rewrite `left4.flatMap(x => f6(x).flatMap(f7))`. This time `s2` itself
still contains four binds.

Write `FM` for `FlatMap`. Each line below is the next tree inspected by
`stepWith`. Read the transformation from the outside inward.

```text
FM(FM(FM(FM(FM(FM(p, f2), f3), f4), f5), f6), f7)
FM(FM(FM(FM(FM(p, f2), f3), f4), f5), k67)
FM(FM(FM(FM(p, f2), f3), f4), k567)
FM(FM(FM(p, f2), f3), k4567)
FM(FM(p, f2), k34567)
FM(p, k234567)
```

Each rewrite stores one new continuation.

```text
k67     = x => f6(x).flatMap(f7)
k567    = x => f5(x).flatMap(k67)
k4567   = x => f4(x).flatMap(k567)
k34567  = x => f3(x).flatMap(k4567)
k234567 = x => f2(x).flatMap(k34567)
```

The first observation is `Right((1, FlatMap(Result(()), k234567)))`.
On the next request, `k234567(())` builds `FlatMap(Output(2), k34567)`.
The interpreter can emit 2 while `k34567` waits on the tail.

Compare this with ordinary function composition. Evaluating
`f1(f2(f3(x)))` requires all three calls to produce the outer result.
Here `f2(x).flatMap(k34567)` stores `k34567` as a field. A later step
decides when to call it.

## Measure the rewrites yourself

```scala
import simple.SimplePulls.Pull
import tracing.PullTrace

def countRewrites(p: Pull[Int, Unit]): Int =
  var count = 0
  val trace = PullTrace { line =>
    if line.trim.startsWith("Reassociate") then count += 1
  }
  assert(p.stepWith(trace).exists(_._1 == 1))
  count

for n <- 2 to 6 do
  val left = (2 to (n + 1)).foldLeft[Pull[Int, Unit]](Pull.Output(1)) {
    (acc, i) => acc >> Pull.Output(i)
  }
  def right(i: Int): Pull[Int, Unit] =
    if i == n + 1 then Pull.Output(i)
    else Pull.Output(i) >> right(i + 1)

  assert(countRewrites(left) == n - 1)
  assert(countRewrites(right(1)) == 0)
```

Replace the callback with `PullTrace.console` to see each tree. The
experiment stops after one observation so it measures the work required
to expose the first output.

## Does this implementation use constant stack space?

**The current simple interpreter can still overflow on a deep left chain.**
The rewrite puts `next.stepWith(trace)` in tail position. A loop can
reuse one stack frame for that transition. In the current compiled
`SimplePulls.Pull`, the JVM bytecode still calls `stepWith` recursively
at that point. Each rewrite can therefore consume another stack frame.

`foldWith` has an `@annotation.tailrec` check for the loop that consumes
successive outputs. It must obtain the first observation before that loop
can advance. A stack overflow inside the first `stepWith` can happen
before `foldWith` has accumulated even one value.

To inspect your build, run `sbt compile` and then use the JDK disassembler
from the repository root with the current sbt and Scala versions.

```sh
javap -c -classpath target/out/jvm/scala-3.10.1/streams-from-scratch/classes 'simple.SimplePulls$Pull'
```

Find `stepWith` and look for a recursive `invokevirtual` after the
reassociation branch. A compiler-optimized loop would jump back to the
start of the loop. An explicit loop or trampoline can also implement that
transition with bounded stack usage. The law establishes that the rewrite
preserves meaning. The interpreter determines the stack cost.

### A million binds before the first output

Imagine building the same left-associated chain as in the counting
exercise, starting at `Output(0)` and appending one million binds. Each
continuation produces one more integer. Suppose we only want `take(1)`.

| What we count | What happens before 0 reaches the consumer |
| --- | --- |
| Source depth | The initial `Output(0)` sits under 1,000,000 `FlatMap` nodes. |
| Work | Each rewrite removes one source link. Reaching depth 1 takes 999,999 rewrites. |
| Original continuations invoked | Zero. The rewrites build closures that remember the pending functions. |
| Live JVM stack frames | The current recursive implementation can add a frame per rewrite. An iterative loop can reuse one frame. |

These counts describe the algorithm assuming it reaches the first output.
The current interpreter can exhaust the JVM stack first. The exact failure
depth depends on the JVM and its stack settings.

If the consumer asks for 1 as well, the first combined continuation
calls `f1(())` and attaches the remaining work to `Output(1)`. That
second request avoids repeating the initial 999,999 rewrites.

### How can a million operations use constant stack space?

Stack depth counts calls that are **live at the same time**. Imagine
pausing just after the third rewrite. Read each column from the bottom up.

```text
Recursive stepWith                 Iterative alternative

stepWith(tree after rewrite 3)
stepWith(tree after rewrite 2)
stepWith(tree after rewrite 1)
stepWith(original tree)            step(current = tree after rewrite 3)
foldWith                           foldWith
```

On the left, each invocation waits to return the answer from the next
call. On the right, the loop replaces `current` and jumps back to its
start. Both perform three rewrites. Only the left column grows taller.

The distinction is visible in the two calls inside `stepWith`.

- `next.stepWith(trace)` is in **tail position**. Its answer is already
  the caller's answer, so a loop could replace that transition.
- `other.stepWith(trace.nested) match ...` must return an observation
  for the caller to inspect. The caller then resumes `f` or attaches it
  to the tail. That call has work pending after it returns.

The compiler checks the `@annotation.tailrec` guarantee on `foldWith`
itself. In the bytecode for this build, `foldWith` calls `stepWith` and
later uses `goto 0` to begin another iteration. The reassociation branch
inside `stepWith` uses `invokevirtual` to call `stepWith` again. A single
iteration of the outer loop can therefore contain many live inner calls.

### Comparing the costs

These bounds cover full consumption of the one-output-per-bind examples
with tracing disabled, constant-time continuations and a fixed-size fold
accumulator. They describe the work required if execution completes.

| Strategy | Work before first output | Total work | Peak JVM stack |
| --- | ---: | ---: | ---: |
| Direct recursive descent through a left chain | O(n) | O(n²) | O(n) |
| Current simple interpreter on a left chain | O(n) | O(n) | O(n) worst case |
| Reassociation in an explicit loop | O(n) | O(n) | O(1) |
| Iterative interpreter with a heap stack of continuations | O(n) | O(n) | O(1) |
| Incremental producer such as `Pull.iterate` | O(1) | O(n) for n outputs | O(1) |

The two iterative strategies are design alternatives. A prebuilt chain
already occupies O(n) heap space. An explicit continuation stack can
also hold O(n) references on the heap. The incremental producer below
builds the next piece only when the consumer requests it.

## Infinitely many steps

A finite left-associated chain needs a starting node. Trying to build
an infinite left side recursively prevents even the first node from
becoming available.

```scala
import simple.SimplePulls.Pull

// Definition only. Calling this recurses before it can construct a FlatMap.
def bad(n: Int): Pull[Int, Unit] =
  bad(n + 1).flatMap(_ => Pull.Output(n))
```

Scala needs the receiver of `.flatMap` first. Evaluating `bad(1)` calls
`bad(2)`, which calls `bad(3)`, and so on until the stack overflows.
Even `bad(1).take(1)` must construct `bad(1)` before it can call `take`.

Put the recursive call inside a continuation and each request can make
progress. This property is called **productivity**.

```scala
import simple.SimplePulls.Pull

def good(n: Int): Pull[Int, Nothing] =
  Pull.Output(n).flatMap(_ => good(n + 1))

assert(good(1).take(6).toList == List(1, 2, 3, 4, 5, 6))
assert(Pull.iterate(1)(_ + 1).take(6).toList == good(1).take(6).toList)
```

```text
First request    Output(1)    good(2) waits inside a function
Second request   Output(2)    good(3) waits inside a function
Third request    Output(3)    good(4) waits inside a function
...
Sixth request    Output(6)    take has enough values and drops the tail
```

`Nothing` is the result type because this producer never finishes on
its own. The repository's `iterate` uses `Output(initial) >> iterate(f(initial))(f)`.
The by-name parameter `next: => Pull[O2, R2]` lets `>>` expand to
`flatMap(_ => next)`. Making that parameter strict would force the
recursive call while constructing the receiver's next argument.

A productive producer can still feed a consumer that never finishes.
`good(1).filter(_ => false).take(1)` searches forever for a match.
`good(1).toList` keeps collecting values until memory runs out.
`good(1).take(6).fold(0)(_ + _)` needs only a running sum and stops at 21.

An infinite producer also differs from a prebuilt chain of 100,000 binds.
The chain already occupies heap space proportional to its length. The
producer can generate one piece at a time and let consumed pieces become
eligible for garbage collection.

Return to [the pure pull walkthrough](simple.md#read-the-trace).
