package effectful

import iomonad.{Monad}
import monoids.Monoid
import tracing.{LabelledFunction, PullTrace}
import iomonad.IO
import scala.compiletime._
/**
 * Stage 2: Effectful streams built on `Pull[F, O, R]`.
 *
 * Adds an effect type constructor `F[_]` (such as [[iomonad.IO]]) so each pull step
 * can suspend side effects like reading from a socket, counter, or file:
 *   - [[Pull.Eval]] suspends a single `F[R]` action whose result is `R` (emitting no outputs).
 *   - [[Pull.Uncons]] becomes an explicit AST constructor because stepping a source now
 *     produces an effect `F[Either[R, (O, Pull[F, O, R])]]`.
 *   - Pure streams still live in the same type via `F = Nothing1`.
 */
object EffectfulPulls:

  /** uninhabited type constructor marking a stream that performs no effects. */
  type Nothing1[A] = Nothing

  /**
   * Reified effectful pull program.
   *
   * @tparam F effect type constructor (e.g. `IO`, or `Nothing1` for pure pulls)
   * @tparam O output element type
   * @tparam R terminal result type
   */
  enum Pull[+F[_], +O, +R]:
    /** Finish immediately inside `F.unit` with `result`, emitting nothing. */
    case Result[+R](result: R) extends Pull[Nothing, Nothing, R]

    /** Emit a single value `value`, then finish with `()`. */
    case Output[+O](value: O) extends Pull[Nothing, O, Unit]

    /**
     * Evaluate an effect `action: F[R]` when stepped and return its value as the pull's
     * terminal result `R`. Emits zero outputs unless followed by `flatMap(Output(_))`.
     */
    case Eval[+F[_], R](action: F[R]) extends Pull[F, Nothing, R]

    /** Run `source` to completion and continue with `f(result)`, keeping `f` on any emitted tail. */
    case FlatMap[+F[_], X, +O, +R](
      source: Pull[F, O, X], f: X => Pull[F, O, R]) extends Pull[F, O, R]

    /**
     * Step `source` inside `F` and deliver its observation (`Either[R, (O, Pull[F, O, R])]`)
     * as this pull's terminal result.
     */
    case Uncons[+F[_], +O, +R](source: Pull[F, O, R])
      extends Pull[F, Nothing, Either[R, (O, Pull[F, O, R])]]

    /**
     * Advance this pull by one step inside effect `F2`, returning either `Left(result)`
     * or `Right((head, tail))`.
     */
    def step[F2[x] >: F[x], O2 >: O, R2 >: R](
      using F: Monad[F2]
    ): F2[Either[R2, (O2, Pull[F2, O2, R2])]] =
      stepWith[F2, O2, R2](PullTrace.silent)

    /** Same as [[step]], emitting build-time and run-time interpreter steps to `trace`. */
    def stepWith[F2[x] >: F[x], O2 >: O, R2 >: R](trace: PullTrace)(
      using F: Monad[F2]
    ): F2[Either[R2, (O2, Pull[F2, O2, R2])]] =
      trace.log(s"Step ${trace.show(this)}")
      this match
        case Result(r) => F.unit(Left(r))
        case Output(o) => F.unit(Right(o, Pull.done))
        case Eval(action) => action.map: r =>
          trace.log(s"Action returned ${trace.show(r)}")
          Left(r)
        case Uncons(source) =>
          // Stepping `source` returns `F2[Either[...]]`; wrapping that in `Left` turns the
          // inner step's outcome into the terminal result of `Uncons`.
          source.stepWith(trace.nested).map: s =>
            trace.log(s"Uncons returns ${trace.show(s)} as a result")
            Left(s.asInstanceOf[R2])
        case FlatMap(source, f) => source match
          // Right-associate nested FlatMaps before inspecting `s2`.
          case FlatMap(s2, g) =>
            val next = s2.flatMap(LabelledFunction.joined(g, f)(x => g(x).flatMap(f)))
            trace.log(s"Reassociate → ${trace.show(next)}")
            next.stepWith(trace)
          case other => other.stepWith(trace.nested).flatMap:
            case Left(r) =>
              val next = f(r)
              trace.log(s"Resume with ${trace.show(r)} → ${trace.show(next)}")
              next.stepWith(trace)
            case Right((hd, tl)) =>
              trace.log("Keep the continuation on the tail")
              F.unit(Right((hd, tl.flatMap(f))))

    /** Fold all outputs into `A` inside effect `F2`, returning `F2[(R2, A)]`. */
    def fold[F2[x] >: F[x], R2 >: R, A](init: A)(f: (A, O) => A)(
      using F: Monad[F2]
    ): F2[(R2, A)] =
      foldWith[F2, R2, A](PullTrace.silent)(init)(f)

    /** Same as [[fold]], logging every step and accumulator update to `trace`. */
    def foldWith[F2[x] >: F[x], R2 >: R, A](trace: PullTrace)(init: A)(f: (A, O) => A)(
      using F: Monad[F2]
    ): F2[(R2, A)] =
      stepWith(trace).flatMap:
        case Left(r) =>
          trace.log(s"Left(${trace.show(r)}) → finish with ${trace.show((r, init))}")
          F.unit((r, init))
        case Right((hd, tl)) =>
          val acc = f(init, hd)
          trace.log(s"Right(${trace.show((hd, tl))}) → accumulator ${trace.show(acc)}")
          tl.foldWith(trace)(acc)(f)

    /** Collect every emitted output into `F2[List[O2]]`. */
    def toList[F2[x] >: F[x]: Monad, O2 >: O]: F2[List[O2]] =
      fold(List.newBuilder[O])((builder, o) => builder += o).map(_(1).result())

    /** Same as [[toList]], logging every step and growing list accumulator to `trace`. */
    def toListWith[F2[x] >: F[x]: Monad, O2 >: O](trace: PullTrace): F2[List[O2]] =
      foldWith(trace)(List.empty[O2])((acc, o) => acc :+ o).map(_(1))

    inline def flatMap[F2[x] >: F[x], O2 >: O, R2](inline f: R => Pull[F2, O2, R2]): Pull[F2, O2, R2] =
      FlatMap(this, LabelledFunction.labelled(f))

    inline def >>[F2[x] >: F[x], O2 >: O, R2](inline next: Pull[F2, O2, R2]): Pull[F2, O2, R2] =
      FlatMap(this, LabelledFunction.andThenRun(next))

    def map[R2](f: R => R2): Pull[F, O, R2] =
      FlatMap(this, LabelledFunction.named("map")(r => Result(f(r))))

    def repeat: Pull[F, O, Nothing] =
      this >> repeat

    def uncons: Pull[F, Nothing, Either[R, (O, Pull[F, O, R])]] =
      Uncons(this)
   
    def take(n: Int): Pull[F, O, Option[R]] =
      if n <= 0 then Result(None)
      else uncons.flatMap:
        case Left(r) => Result(Some(r))
        case Right((hd, tl)) => Output(hd) >> tl.take(n - 1)

    def takeWhile(f: O => Boolean): Pull[F, O, Pull[F, O, R]] =
      uncons.flatMap:
        case Left(r) => Result(Result(r))
        case Right((hd, tl)) =>
          if f(hd) then Output(hd) >> tl.takeWhile(f)
          else Result(Output(hd) >> tl)

    def dropWhile(f: O => Boolean): Pull[F, Nothing, Pull[F, O, R]] =
      uncons.flatMap:
        case Left(r) => Result(Result(r))
        case Right((hd, tl)) =>
          if f(hd) then tl.dropWhile(f)
          else Result(Output(hd) >> tl)

    def mapOutput[O2](f: O => O2): Pull[F, O2, R] =
      uncons.flatMap:
        case Left(r) => Result(r)
        case Right((hd, tl)) => Output(f(hd)) >> tl.mapOutput(f)

    def filter(p: O => Boolean): Pull[F, O, R] =
      uncons.flatMap:
        case Left(r) => Result(r)
        case Right((hd, tl)) =>
          (if p(hd) then Output(hd) else Pull.done) >> tl.filter(p)

    def count: Pull[F, Int, R] =
      def go(total: Int, p: Pull[F, O, R]): Pull[F, Int, R] =
        p.uncons.flatMap:
          case Left(r) => Result(r)
          case Right((_, tl)) =>
            val newTotal = total + 1
            Output(newTotal) >> go(newTotal, tl)
      Output(0) >> go(0, this)

    def tally[O2 >: O](using m: Monoid[O2]): Pull[F, O2, R] =
      def go(total: O2, p: Pull[F, O, R]): Pull[F, O2, R] =
        p.uncons.flatMap:
          case Left(r) => Result(r)
          case Right((hd, tl)) =>
            val newTotal = m.combine(total, hd)
            Output(newTotal) >> go(newTotal, tl)
      Output(m.empty) >> go(m.empty, this)

    def mapAccumulate[S, O2](init: S)(f: (S, O) => (S, O2)): Pull[F, O2, (S, R)] =
      uncons.flatMap:
        case Left(r) => Result((init, r))
        case Right((hd, tl)) =>
          val (s, out) = f(init, hd)
          Output(out) >> tl.mapAccumulate(s)(f)

  object Pull:

    val done: Pull[Nothing, Nothing, Unit] = Result(())

    def unfold[O, R](init: R)(f: R => Either[R, (O, R)]): Pull[Nothing1, O, R] =
      f(init) match
        case Left(r) => Result(r)
        case Right((o, r2)) => Output(o) >> unfold(r2)(f)

    def unfoldEval[F[_], O, R](init: R)(f: R => F[Either[R, (O, R)]]): Pull[F, O, R] =
      Pull.Eval(f(init)).flatMap:
        case Left(r) => Result(r)
        case Right((o, r2)) => Output(o) >> unfoldEval(r2)(f)

    extension [F[_], R](self: Pull[F, Int, R])
      def slidingMean(n: Int): Pull[F, Double, R] =
        def go(window: collection.immutable.Queue[Int], p: Pull[F, Int, R]): Pull[F, Double, R] =
          p.uncons.flatMap:
            case Left(r) => Result(r)
            case Right((hd, tl)) =>
              val newWindow = if window.size < n then window :+ hd else window.tail :+ hd
              val meanOfNewWindow = newWindow.sum / newWindow.size.toDouble
              Output(meanOfNewWindow) >> go(newWindow, tl)
        go(collection.immutable.Queue.empty, self)

    given pullGivenInstance[F[_], O]: Monad[[x] =>> Pull[F, O, x]] with
      def unit[A](a: => A): Pull[F, O, A] = Result(a)
      extension [A](pa: Pull[F, O, A])
        def flatMap[B](f: A => Pull[F, O, B]): Pull[F, O, B] =
          pa.flatMap(f)
        override def map[B](f: A => B): Pull[F, O, B] =
          pa.map(f)

    extension [F[_], O](self: Pull[F, O, Unit])
      def flatMapOutput[O2](f: O => Pull[F, O2, Unit]): Pull[F, O2, Unit] =
        self.uncons.flatMap:
          case Left(()) => Result(())
          case Right((hd, tl)) =>
            f(hd) >> tl.flatMapOutput(f)

    extension [F[_], O](self: Pull[F, O, Unit])
      def toStream: Stream[F, O] = self

  end Pull

  opaque type Stream[+F[_], +O] = Pull[F, O, Unit]
  object Stream:
    def empty: Stream[Nothing1, Nothing] = Pull.done

    def apply[O](os: O*): Stream[Nothing1, O] =
      fromList(os.toList)

    def fromList[O](os: List[O]): Stream[Nothing1, O] =
      os match
        case Nil => Pull.done
        case hd :: tl => Pull.Output(hd) >> fromList(tl)

    def fromLazyList[O](os: LazyList[O]): Stream[Nothing1, O] =
      os match
        case LazyList() => Pull.done
        case hd #:: tl => Pull.Output(hd) >> fromLazyList(tl)

    def unfold[O, R](init: R)(f: R => Option[(O, R)]): Stream[Nothing1, O] =
      Pull.unfold(init)(r => f(r).toRight(r)).void

    def continually[O](o: O): Stream[Nothing1, O] =
      Pull.Output(o) >> continually(o)

    def iterate[O](initial: O)(f: O => O): Stream[Nothing1, O] =
      Pull.Output(initial) >> iterate(f(initial))(f)

    /** Evaluate `fo` when demanded and emit its single result as a stream element. */
    def eval[F[_], O](fo: F[O]): Stream[F, O] =
      Pull.Eval(fo).flatMap(Pull.Output(_))

    //def emit[F[_] >: Nothing1, O](o: O): Stream[F, O] = Pull.Output(o).toStream

    def unfoldEval[F[_], O, R](init: R)(f: R => F[Option[(O, R)]]): Stream[F, O] =
      Pull.Eval(f(init)).flatMap:
        case None => Stream.empty
        case Some((o, r)) => Pull.Output(o) ++ unfoldEval(r)(f)

    extension [F[_], O](self: Stream[F, O])
      def toPull: Pull[F, O, Unit] = self

      def fold[A](init: A)(f: (A, O) => A)(using Monad[F]): F[A] =
        self.fold(init)(f).map(_(1))

      def foldWith[A](trace: PullTrace)(init: A)(f: (A, O) => A)(using Monad[F]): F[A] =
        self.foldWith(trace)(init)(f).map(_(1))

      def toList(using Monad[F]): F[List[O]] =
        self.toList

      def toListWith(trace: PullTrace)(using Monad[F]): F[List[O]] =
        self.toListWith(trace)

      def run(using Monad[F]): F[Unit] =
        fold(())((_, _) => ()).map(_(1))

      def run2(using Monad[F]): F[Unit] =
        self.fold(())((_, _) => ()).map(_(1))

      def ++(that: => Stream[F, O]): Stream[F, O] =
        self >> that

      def repeat: Stream[F, O] =
        self.repeat

      def take(n: Int): Stream[F, O] =
        self.take(n).void

      def filter(p: O => Boolean): Stream[F, O] =
        self.filter(p)

      def map[O2](f: O => O2): Stream[F, O2] =
        self.mapOutput(f)

      def flatMap[O2](f: O => Stream[F, O2]): Stream[F, O2] =
        self.flatMapOutput(f)

      /** Map each element through an effectful function `O => F[O2]` and emit its results. */
      def mapEval[O2](f: O => F[O2]): Stream[F, O2] =
        Stream.flatMap(self)(o => Stream.eval(f(o)))

    /** Pure-stream interpreters using a trampoline (`TailRec`), requiring no `IO` pool. */
    extension [O](self: Stream[Nothing1, O])
      def fold[A](init: A)(f: (A, O) => A): A =
        self.fold(init)(f)(using Monad.tailrecMonad).result(1)

      def foldWith[A](trace: PullTrace)(init: A)(f: (A, O) => A): A =
        self.foldWith(trace)(init)(f)(using Monad.tailrecMonad).result(1)

      def toList: List[O] =
        self.toList(using Monad.tailrecMonad).result

      def toListWith(trace: PullTrace): List[O] =
        self.toListWith(trace)(using Monad.tailrecMonad).result

  type Pipe[F[_], -I, +O] = Stream[F, I] => Stream[F, O]

end EffectfulPulls
