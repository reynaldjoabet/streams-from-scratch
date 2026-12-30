# Reading FS2 terminology alongside this project

This is a vocabulary guide for readers coming from FS2. The examples use
the local Scala types. The project has no FS2 dependency.

## What does it mean to reify a stream?

Imagine writing a loop that reads a value, transforms it and immediately
calls the next function. The language runtime keeps track of what should
happen after each call. A pull makes part of that control flow explicit.
`FlatMap(source, f)` stores both a source and the function to call when it
finishes. This representation of an operation as data is called
**reification**.

Because the interpreter can inspect that data, it can attach work to a
tail, rearrange nested continuations or stop before requesting another
value. The ordinary JVM call stack still exists. A continuation stored in a
pull is a Scala function and can itself call other functions.

## Concatenation and demand

```scala
import simple.SimplePulls.Stream

val letters = Stream('a', 'b') ++ Stream('x', 'y')
assert(letters.toList == List('a', 'b', 'x', 'y'))
assert(letters.take(3).toList == List('a', 'b', 'x'))
```

The left stream supplies the first two letters. Once it finishes, `++`
starts the right stream. The second assertion asks for just one letter
from that side. If the left side were infinite, no request would reach
the right side. Concatenation preserves order and does not interleave
the inputs.

## Translate familiar operations

| FS2 expression or idea | Closest local operation | Detail to watch |
| --- | --- | --- |
| `Stream[F, O]` | `EffectfulPulls.Stream[F, O]` | The local stream wraps a unit-result pull |
| `Pull[F, O, R]` | `EffectfulPulls.Pull[F, O, R]` | An output node here emits a single element |
| `evalMap` | `mapEval` | The mapping function returns an effect |
| `compile.toList` | `toList` | The pure overload returns a list directly |
| `compile.drain` | `run` | The local `drain` in the later stages still returns a stream |
| `Stream.bracket(acquire)(release)` | `Resources.Stream.resource(acquire)(release)` | Cleanup is tied to a scope |

These correspondences describe intent. This interpreter steps one element
at a time, and its local `IO` and `Task` have their own runtime. The
resource examples cover completion, early stopping and failures represented
by `Task`. They provide no cancellation protocol or guarantee for arbitrary
exceptions thrown outside the effect.

Return to the [pure pull trace](simple.md) or follow the
[resource lifetime walkthrough](effectful.md#closing-a-resource).
