import java.util.concurrent.Executors

import iomonad.IO
import iomonad.Task

/**
  * End-to-end walkthrough of all four stream stages in this repository:
  *   1. Pure demand-driven streams ([[simple.SimplePulls]])
  *   2. Lazy effectful IO streams ([[effectful.EffectfulPulls]])
  *   3. Mid-stream error recovery ([[errorhandling.ErrorHandling]])
  *   4. Scoped resource safety ([[resources.Resources]])
  *
  * Each stage defines its own `Pull` and `Stream`, so imports are kept inside separate `locally:`
  * blocks. Run with `sbt 'runMain Main'`. For step-by-step interpreter logs, run
  * `sbt 'runMain TraceExample'`.
  */
object Main:

  def main(args: Array[String]): Unit =
    pure()
    val pool = Executors.newFixedThreadPool(2)
    try
      // Stage 2: Lazy effects — constructing `program` executes 0 reads;
      // running it pulls exactly 3 reads from an otherwise infinite `.repeat` stream.
      locally:
        import effectful.EffectfulPulls.Stream
        var reads   = 0
        val source  = Stream.eval(IO { reads += 1; reads }).repeat
        val program = source.map(_ * 10).take(3).toList
        assert(reads == 0)
        val values = program.unsafeRunSync(pool)
        assert(values == List(10, 20, 30) && reads == 3)
        println(s"Effectful outputs = $values")

      // Stage 3: Error recovery — `1` is emitted before the failure; `handleErrorWith`
      // keeps the handler attached to the tail, catches `failure`, and emits `-1`.
      locally:
        import errorhandling.ErrorHandling.Stream
        val failure   = new IllegalArgumentException("invalid reading")
        val source    = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](failure)
        val recovered = source.handleErrorWith { error =>
          assert(error eq failure)
          Stream.eval(Task.now(-1))
        }
        val values = recovered.toList.unsafeRunSync(pool)
        assert(values == List(1, -1))
        println(s"Recovered outputs = $values")

      // Stage 4: Resource scopes — `take(2)` stops after converting 32°F and 212°F
      // (skipping 50°F), yet the scope still guarantees the `close` finalizer runs.
      locally:
        import resources.Resources.Stream
        import resources.ResourcesExample.conversion
        val events   = scala.collection.mutable.ListBuffer.empty[String]
        def readings = Stream.resource(Task {
          events += "open"
          List(" 32 ", "", "# skip", "bad", "212", "50")
        })(_ => Task { events += "close"; () })
        val lines                            = readings.flatMap(xs => Stream.fromList(xs))
        val converted                        = conversion(lines).take(2)
        val sum                              = converted.fold(0.0)(_ + _.toDouble).unsafeRunSync(pool)
        val readingsToSum: Stream[Task, Int] = Stream(2, 3, 4)
        assert(readingsToSum.fold(1)(_ + _).unsafeRunSync(pool) == 10)
        assert(sum == 100.0 && events.toList == List("open", "close"))
        println(s"Celsius sum = $sum (${events.mkString(", ")})")
    finally pool.shutdown()

  // Stage 1: Pure pull — filtering before `take(2)` pulls 1 (skip), 2 (keep),
  // 3 (skip), 4 (keep), and never needs to inspect 5 or 6.
  private def pure(): Unit =
    import simple.SimplePulls.{Pull, Stream}
    val source = Stream(1, 2, 3, 4, 5, 6)
    val values = source.filter(_ % 2 == 0).take(2).toList
    assert(values == List(2, 4))
    val pull = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
    assert(pull.fold(0)(_ + _) == ("done", 6))
    println(s"Pure outputs = $values")

object TraversalExample {

  /**
    * Traverse depends on the Applicative type class because we need to combine effects. An
    * Applicative provides methods to wrap values (pure) and to apply functions over effects (map2
    * or ap)
    */
  trait Traverse[F[_]] {

    // Traverse applies a function to each element in F[A], collecting results in an effect G[_]
    def traverse[G[_], A, B](fa: F[A])(f: A => G[B])(implicit applicative: Applicative[G]): G[F[B]]

    // Sequence converts F[G[A]] into G[F[A]]
    def sequence[G[_], A](fga: F[G[A]])(implicit applicative: Applicative[G]): G[F[A]] =
      traverse(fga)(identity)

  }

  trait Applicative[F[_]] {

    def pure[A](a: A): F[A]

    def ap[A, B](ff: F[A => B])(fa: F[A]): F[B] =
      map2(ff, fa)((f, a) => f(a))

    // Combines two effects F[A] and F[B] into F[C] using a function (A, B) => C
    def map2[A, B, C](fa: F[A], fb: F[B])(f: (A, B) => C): F[C]

  }

  object ListTraverse extends Traverse[List] {

    def traverse[G[_], A, B](
      fa: List[A]
    )(f: A => G[B])(implicit applicative: Applicative[G]): G[List[B]] = {
      fa.foldRight(applicative.pure(List.empty[B])) { (a, acc) =>
        applicative.map2(f(a), acc)(_ :: _)
      }
    }

  }

  object OptionApplicative extends Applicative[Option] {

    def pure[A](a: A): Option[A] = Some(a)

    override def ap[A, B](ff: Option[A => B])(fa: Option[A]): Option[B] =
      map2(ff, fa)((f, a) => f(a))

    def map2[A, B, C](fa: Option[A], fb: Option[B])(f: (A, B) => C): Option[C] =
      (fa, fb) match {
        case (Some(a), Some(b)) => Some(f(a, b))
        case _                  => None
      }

  }

  def main(args: Array[String]): Unit = {
    val result =
      ListTraverse.traverse(List(1, 2, 3))(n => Option.when(n % 2 == 0)(n))(using OptionApplicative)
    assert(result.isEmpty)
    println(result)

    val inputs: List[Option[Int]] = List(Some(1), Some(2), Some(3))
    val sequenced                 = ListTraverse.sequence(inputs)(using OptionApplicative)
    assert(sequenced.contains(List(1, 2, 3)))
    println(sequenced)
  }

}
