package simple

import iomonad.{IO, Monad}
import monoids.Monoid
import tracing.{LabelledFunction, PullTrace}

/**
 * Stage 1: Pure, demand-driven streams built on `Pull[O, R]`.
 *
 * There are no side effects, errors, or resource scopes here — only the core
 * pull-based control flow:
 *   - A [[Pull]] is an AST describing a computation that emits zero or more
 *     outputs of type `O` and eventually terminates with one final result `R`.
 *   - Consumers drive execution one element at a time via [[Pull.step]].
 *   - [[Stream]] is an opaque alias for `Pull[O, Unit]` whose `flatMap`
 *     concatenates output streams (`flatMapOutput`) rather than chaining final results.
 */
object SimplePulls:

  /**
   * Reified pull-based stream program.
   *
   * @tparam O output element type (emitted zero or more times)
   * @tparam R terminal result type (returned once when the pull finishes)
   */
  enum Pull[+O, +R]:
    /** Finish immediately without emitting any output, returning `result`. */
    case Result[+R](result: R) extends Pull[Nothing, R]

    /** Emit a single value `value`, then finish with `()`. */
    case Output[+O](value: O) extends Pull[O, Unit]

    /**
     * Run `source` until it finishes with some `x: X`, then continue with `f(x)`.
     * While `source` is still emitting outputs, `f` stays attached to the tail.
     */
    case FlatMap[X, +O, +R](source: Pull[O, X], f: X => Pull[O, R]) extends Pull[O, R]

    /**
     * Advance this pull just enough to produce either:
     *   - `Left(result)` if the pull has finished, or
     *   - `Right((head, tail))` for the next emitted element and remaining program.
     *
     * Pending continuations stay attached to `tail` so each step exposes at most one output.
     */
    def step: Either[R, (O, Pull[O, R])] = stepWith(PullTrace.silent)

    /** Same as [[step]], emitting interpreter events to `trace`. */
    def stepWith(trace: PullTrace): Either[R, (O, Pull[O, R])] =
      trace.log(s"Step ${trace.show(this)}")
      this match
        case Result(r) => Left(r)
        case Output(o) => Right((o, Pull.done))
        case FlatMap(source, f) => source match
          // Right-associate `(s2.flatMap(g)).flatMap(f)` into `s2.flatMap(x => g(x).flatMap(f))`
          // so the interpreter can inspect `s2` directly instead of recursing down left-nested FlatMaps.
          case FlatMap(s2, g) =>
            val next = s2.flatMap(LabelledFunction.joined(g, f)(x => g(x).flatMap(f)))
            trace.log(s"Reassociate → ${trace.show(next)}")
            next.stepWith(trace)
          case other => other.stepWith(trace.nested) match
            case Left(r) =>
              val next = f(r)
              trace.log(s"Resume with ${trace.show(r)} → ${trace.show(next)}")
              next.stepWith(trace)
            case Right((hd, tl)) =>
              // Do not call `f` yet — `other` still has remaining work in `tl`.
              trace.log("Keep the continuation on the tail")
              Right((hd, tl.flatMap(f)))

    /** Consume all outputs in constant memory (when `A` is fixed-size), returning `(result, accumulator)`. */
    final def fold[A](init: A)(f: (A, O) => A): (R, A) =
      foldWith(PullTrace.silent)(init)(f)

    /** Same as [[fold]], logging every step and accumulator update to `trace`. */
    @annotation.tailrec
    final def foldWith[A](trace: PullTrace)(init: A)(f: (A, O) => A): (R, A) =
      stepWith(trace) match
        case Left(r) =>
          trace.log(s"Left(${trace.show(r)}) → finish with ${trace.show((r, init))}")
          (r, init)
        case Right((hd, tl)) =>
          val acc = f(init, hd)
          trace.log(s"Right(${trace.show((hd, tl))}) → accumulator ${trace.show(acc)}")
          tl.foldWith(trace)(acc)(f)

    /** Collect every emitted output into a `List` and discard the final result. */
    def toList: List[O] =
      fold(List.newBuilder[O])((bldr, o) => bldr += o)(1).result()

    /** Same as [[toList]], logging interpreter steps to `trace`. */
    def toListWith(trace: PullTrace): List[O] =
      foldWith(trace)(List.empty[O])((acc, o) => acc :+ o)(1)

    /** Sequence another pull after this one finishes, receiving this pull's final result `R`. */
    inline def flatMap[O2 >: O, R2](inline f: R => Pull[O2, R2]): Pull[O2, R2] =
      FlatMap(this, LabelledFunction.labelled(f))

    /**
     * Sequence `next` after this pull finishes, ignoring this pull's final result.
     * `next` is passed by name so infinite or recursive pulls stay lazy.
     */
    inline def >>[O2 >: O, R2](inline next: Pull[O2, R2]): Pull[O2, R2] =
      FlatMap(this, LabelledFunction.andThenRun(next))

    /** Transform the terminal result `R` without touching emitted outputs `O`. */
    def map[R2](f: R => R2): Pull[O, R2] =
      FlatMap(this, LabelledFunction.named("map")(r => Result(f(r))))

    /** Emit all outputs of this pull over and over forever. */
    def repeat: Pull[O, Nothing] =
      this >> repeat

    /**
     * Observe one step of this pull as the *result* of a zero-output pull.
     *
     * Because `uncons` emits `Nothing`, the caller's `flatMap` can decide whether to
     * forward the head (`Output(hd)`), skip it (`Pull.done`), transform it, or stop early.
     * Wrapping `Result(step)` behind `Pull.done >> ...` delays stepping until demanded.
     */
    def uncons: Pull[Nothing, Either[R, (O, Pull[O, R])]] =
      Pull.done >> Result(step)

    /**
     * Emit at most `n` outputs.
     *
     * Returns `None` once the budget hits 0 (without stepping the source an extra time),
     * or `Some(r)` only if the source itself finishes before `n` elements are emitted.
     */
    def take(n: Int): Pull[O, Option[R]] =
      if n <= 0 then Result(None)
      else uncons.flatMap:
        case Left(r) => Result(Some(r))
        case Right((hd, tl)) => Output(hd) >> tl.take(n - 1)

    def drop(n: Int): Pull[O, R] =
      if n <= 0 then this
      else uncons.flatMap:
        case Left(r) => Result(r)
        case Right((_, tl)) => tl.drop(n - 1)

    def takeWhile(f: O => Boolean): Pull[O, Pull[O, R]] =
      uncons.flatMap:
        case Left(r) => Result(Result(r))
        case Right((hd, tl)) =>
          if f(hd) then Output(hd) >> tl.takeWhile(f)
          else Result(Output(hd) >> tl)

    def dropWhile(f: O => Boolean): Pull[Nothing, Pull[O, R]] =
      uncons.flatMap:
        case Left(r) => Result(Result(r))
        case Right((hd, tl)) =>
          if f(hd) then tl.dropWhile(f)
          else Result(Output(hd) >> tl)

    def mapOutput[O2](f: O => O2): Pull[O2, R] =
      uncons.flatMap:
        case Left(r) => Result(r)
        case Right((hd, tl)) => Output(f(hd)) >> tl.mapOutput(f)

    def filter(p: O => Boolean): Pull[O, R] =
      uncons.flatMap:
        case Left(r) => Result(r)
        case Right((hd, tl)) =>
          (if p(hd) then Output(hd) else Pull.done) >> tl.filter(p)

    def count: Pull[Int, R] =
      def go(total: Int, p: Pull[O, R]): Pull[Int, R] =
        p.uncons.flatMap:
          case Left(r) => Result(r)
          case Right((_, tl)) =>
            val newTotal = total + 1
            Output(newTotal) >> go(newTotal, tl)
      Output(0) >> go(0, this)

    def tally[O2 >: O](using m: Monoid[O2]): Pull[O2, R] =
      def go(total: O2, p: Pull[O, R]): Pull[O2, R] =
        p.uncons.flatMap:
          case Left(r) => Result(r)
          case Right((hd, tl)) =>
            val newTotal = m.combine(total, hd)
            Output(newTotal) >> go(newTotal, tl)
      Output(m.empty) >> go(m.empty, this)

    def mapAccumulate[S, O2](init: S)(f: (S, O) => (S, O2)): Pull[O2, (S, R)] =
      uncons.flatMap:
        case Left(r) => Result((init, r))
        case Right((hd, tl)) =>
          val (s, out) = f(init, hd)
          Output(out) >> tl.mapAccumulate(s)(f)

    def countViaMapAccumulate: Pull[Int, R] =
      Output(0) >> mapAccumulate(0)((s, o) => (s + 1, s + 1)).map(_(1))

    def tallyViaMapAccumulate[O2 >: O](using m: Monoid[O2]): Pull[O2, R] =
      Output(m.empty) >> mapAccumulate(m.empty): (s, o) =>
        val s2 = m.combine(s, o)
        (s2, s2)
      .map(_(1))

  object Pull:
    val done: Pull[Nothing, Unit] = Result(())

    def fromList[O](os: List[O]): Pull[O, Unit] =
      os match
        case Nil => done
        case hd :: tl => Output(hd) >> fromList(tl)

    def fromLazyList[O](os: LazyList[O]): Pull[O, Unit] =
      os match
        case LazyList() => done
        case hd #:: tl => Output(hd) >> fromLazyList(tl)

    def unfold[O, R](init: R)(f: R => Either[R, (O, R)]): Pull[O, R] =
      f(init) match
        case Left(r) => Result(r)
        case Right((o, r2)) => Output(o) >> unfold(r2)(f)

    def fromListViaUnfold[O](os: List[O]): Pull[O, Unit] =
      unfold(os):
        case Nil => Left(Nil)
        case hd :: tl => Right((hd, tl))
      .map(_ => ())

    def fromLazyListViaUnfold[O](os: LazyList[O]): Pull[O, Unit] =
      unfold(os):
        case LazyList() => Left(LazyList())
        case hd #:: tl => Right((hd, tl))
      .map(_ => ())

    def continually[O](o: O): Pull[O, Nothing] =
      Output(o) >> continually(o)

    def continuallyViaRepeat[O](o: O): Pull[O, Nothing] =
      Output(o).repeat

    def iterate[O](initial: O)(f: O => O): Pull[O, Nothing] =
      Output(initial) >> iterate(f(initial))(f)

    extension [R](self: Pull[Int, R])
      def slidingMean(n: Int): Pull[Double, R] =
        def go(window: collection.immutable.Queue[Int], p: Pull[Int, R]): Pull[Double, R] =
          p.uncons.flatMap:
            case Left(r) => Result(r)
            case Right((hd, tl)) =>
              val newWindow = if window.size < n then window :+ hd else window.tail :+ hd
              val meanOfNewWindow = newWindow.sum / newWindow.size.toDouble
              Output(meanOfNewWindow) >> go(newWindow, tl)
        go(collection.immutable.Queue.empty, self)

      def slidingMeanViaMapAccumulate(n: Int): Pull[Double, R] =
        self.mapAccumulate(collection.immutable.Queue.empty[Int]): (window, o) =>
          val newWindow = if window.size < n then window :+ o else window.tail :+ o
          val meanOfNewWindow = newWindow.sum / newWindow.size.toDouble
          (newWindow, meanOfNewWindow)
        .map(_(1))

    given [O]: Monad[[x] =>> Pull[O, x]] with
      def unit[A](a: => A): Pull[O, A] = Result(a)
      extension [A](pa: Pull[O, A])
        def flatMap[B](f: A => Pull[O, B]): Pull[O, B] =
          pa.flatMap(f)
        override def map[B](f: A => B): Pull[O, B] =
          pa.map(f)

    extension [O](self: Pull[O, Unit])
      def flatMapOutput[O2](f: O => Pull[O2, Unit]): Pull[O2, Unit] =
        self.uncons.flatMap:
          case Left(()) => Result(())
          case Right((hd, tl)) =>
            f(hd) >> tl.flatMapOutput(f)
    val outputMonad: Monad[[x] =>> Pull[x, Unit]] = new:
      def unit[A](a: => A): Pull[A, Unit] = Output(a)
      extension [A](pa: Pull[A, Unit])
        def flatMap[B](f: A => Pull[B, Unit]): Pull[B, Unit] =
          pa.flatMapOutput(f)

    extension [O](self: Pull[O, Unit])
      def toStream: Stream[O] = self

  /**
   * User-facing stream abstraction: an opaque `Pull[O, Unit]`.
   *
   * Unlike `Pull`'s monad (which sequences terminal results `R`), `Stream`'s monad
   * sequences emitted outputs `O` via `flatMapOutput`.
   */
  opaque type Stream[+O] = Pull[O, Unit]
  object Stream:
    def apply[O](os: O*): Stream[O] =
      Pull.fromList(os.toList).toStream
    extension [O](self: Stream[O])
      def toPull: Pull[O, Unit] = self

      def fold[A](init: A)(f: (A, O) => A): A =
        self.fold(init)(f)(1)

      def foldWith[A](trace: PullTrace)(init: A)(f: (A, O) => A): A =
        self.foldWith(trace)(init)(f)(1)

      def toList: List[O] =
        self.toList

      def toListWith(trace: PullTrace): List[O] =
        self.toListWith(trace)

      def take(n: Int): Stream[O] =
        self.take(n).void

      def filter(p: O => Boolean): Stream[O] =
        self.filter(p).toStream

      def ++(that: => Stream[O]): Stream[O] =
        self >> that

    given Monad[Stream] with
      def unit[A](a: => A): Stream[A] = Pull.Output(a)
      extension [A](sa: Stream[A])
        def flatMap[B](f: A => Stream[B]): Stream[B] =
          sa.flatMapOutput(f)

  /** A reusable stream transformation from `Stream[I]` to `Stream[O]`. */
  type Pipe[-I, +O] = Stream[I] => Stream[O]

end SimplePulls

object SimplePullExamples:
  import SimplePulls.{Pipe, Stream, Pull}

  val nonEmpty: Pipe[String, String] =
    _.filter(_.nonEmpty)

  val lowerCase: Pipe[String, String] =
    _.map(_.toLowerCase)

  val normalize: Pipe[String, String] =
    nonEmpty andThen lowerCase

  val lines = Stream("Hello", "", "World!")
  val normalized = normalize(lines)
  import scala.util.chaining.scalaUtilChainingOps
  val normalized2 = lines.pipe(normalize)
  val normalized3 = lines.pipe(nonEmpty).pipe(lowerCase)

  def count[A]: Pipe[A, Int] = _.toPull.count.void.toStream

  def exists[I](f: I => Boolean): Pipe[I, Boolean] =
    src => src.map(f).toPull.tally(using Monoid.booleanOr).toStream

  def takeThrough[I](f: I => Boolean): Pipe[I, I] =
    src => src.toPull.takeWhile(f).flatMap(remainder => remainder.take(1)).void.toStream

  def dropWhile[I](f: I => Boolean): Pipe[I, I] =
    src => src.toPull.dropWhile(f).flatMap(remainder => remainder).void.toStream

  def existsHalting[I](f: I => Boolean): Pipe[I, Boolean] =
    exists(f) andThen takeThrough(!_) andThen dropWhile(!_)

  def last[I](init: I): Pipe[I, I] =
    def go(value: I, p: Pull[I, Unit]): Pull[I, Unit] =
      p.uncons.flatMap:
        case Left(_) => Pull.Output(value)
        case Right((hd, tl)) => go(hd, tl)
    src => go(init, src.toPull).toStream

  def existsHalting2[I](f: I => Boolean): Pipe[I, Boolean] =
    exists(f) andThen takeThrough(!_) andThen last(false)

  def countGt40K[I]: Pipe[I, Boolean] =
    count andThen existsHalting(_ > 40000)

  def fromIterator[O](itr: Iterator[O]): Stream[O] =
    Pull.unfold(itr)(itr =>
      if itr.hasNext then Right((itr.next(), itr))
      else Left(itr)
    ).void.toStream

  def processFile[A](
    file: java.io.File,
    p: Pipe[String, A],
  )(using m: Monoid[A]): IO[A] = IO:
    val source = scala.io.Source.fromFile(file)
    try fromIterator(source.getLines()).pipe(p).fold(m.empty)(m.combine)
    finally source.close()

  def checkFileForGt40K(file: java.io.File): IO[Boolean] =
    processFile(file, count andThen exists(_ > 40000))(using Monoid.booleanOr)

  def toCelsius(fahrenheit: Double): Double =
    (5.0 / 9.0) * (fahrenheit - 32.0)

  def trimmed: Pipe[String, String] =
    src => src.map(_.trim)

  def nonComment: Pipe[String, String] =
    src => src.filter(_.charAt(0) != '#')

  def asDouble: Pipe[String, Double] =
    src => src.flatMap: s =>
      s.toDoubleOption match
        case Some(d) => Stream(d)
        case None => Stream()

  def convertToCelsius: Pipe[Double, Double] =
    src => src.map(toCelsius)

  val conversion: Pipe[String, Double] =
    trimmed andThen 
    nonEmpty andThen 
    nonComment andThen 
    asDouble andThen 
    convertToCelsius

  import java.nio.file.{Files, Paths}

  def convert(inputFile: String, outputFile: String): IO[Unit] = IO:
    val source = scala.io.Source.fromFile(inputFile)
    try
      val writer = Files.newBufferedWriter(Paths.get(outputFile))
      try
        fromIterator(source.getLines())
          .pipe(conversion)
          .fold(()): (_, a) =>
            writer.write(a.toString)
            writer.newLine()
      finally writer.close()
    finally source.close()