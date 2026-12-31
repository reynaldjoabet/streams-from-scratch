package resources


import iomonad.{IO, Monad}
import monoids.Monoid
import tracing.{LabelledFunction, PullTrace}
import scala.util.{Success, Failure}
import java.util.concurrent.atomic.AtomicReference
import java.io.BufferedWriter
import iomonad.MonadThrow
import iomonad.SyncTask

/**
 * Stage 4: Resource-safe streams with lexical scopes and guaranteed finalizers.
 *
 * Why `onComplete` from Stage 3 is not enough:
 *   If a consumer stops early with `take(n)`, any cleanup appended with `++` is never
 *   reached. To guarantee cleanup on normal completion, early termination, AND failure,
 *   this stage tracks acquired resources inside a tree of [[Scope]]s:
 *
 *   - [[Pull.OpenScope]] opens a child scope and registers an optional finalizer.
 *   - [[Pull.WithScope]] keeps the active scope ID attached to the tail across emitted
 *     elements and closes it when its inner pull finishes or fails.
 *   - [[Pull.FlatMapOutput]] is promoted to a primitive AST node (instead of being written
 *     via `uncons`) so an outer resource scope stays open while inner streams consume it.
 *   - [[Pull.fold]] creates a root scope and always closes it (and all remaining child
 *     scopes in LIFO order) once traversal ends or fails.
 */
object Resources:

  type Nothing1[A] = Nothing

  /** Effectful, lock-free mutable cell backed by `AtomicReference`. */
  final class Ref[F[_], A] private (
    underlying: AtomicReference[A],
    delay: [A] => (() => A) => F[A]
  ):
    def get: F[A] = delay(() => underlying.get)
    def set(a: A): F[Unit] = delay(() => underlying.set(a))
    def modify[B](f: A => (A, B)): F[B] = delay: () =>
      @annotation.tailrec
      def loop(): B =
        val oldA = underlying.get
        val (newA, result) = f(oldA)
        if underlying.compareAndSet(oldA, newA) then result else loop()
      loop()

  object Ref:
    def apply[F[_], A](initial: A)(using F: Monad[F]): Ref[F, A] =
      new Ref(new AtomicReference[A](initial),
        [A] => (th: () => A) => F.unit(()).map(_ => th()))

  /** Unique identity token for a [[Scope]] (compared by reference equality). */
  final class Id

  /**
   * A node in the active resource-scope tree.
   *
   * Each open scope holds its own finalizer and an ordered vector of child scopes.
   * Closing a scope transitions it idempotently to `State.Closed`, closes all child
   * scopes in reverse registration (LIFO) order, and then runs its own finalizer.
   */
  final class Scope[F[_]](parent: Option[Scope[F]], val id: Id, state: Ref[F, Scope.State[F]])(using F: MonadThrow[F]):
    import Scope.State

    /** Open a child scope with `finalizer`, attaching it to this scope (or the nearest open ancestor). */
    def open(finalizer: F[Unit]): F[Scope[F]] =
      openWith(finalizer, PullTrace.silent)

    /** Same as [[open]], logging scope creation to `trace`. */
    def openWith(finalizer: F[Unit], trace: PullTrace): F[Scope[F]] =
      state.modify:
        case State.Open(myFinalizer, subscopes) =>
          val sub = new Scope(Some(this), new Id, Ref(State.Open(finalizer, Vector.empty)))
          trace.log(s"Opened ${trace.scopeLabel(sub.id)} (parent: ${trace.scopeLabel(this.id)})")
          State.Open(myFinalizer, subscopes :+ sub) -> F.unit(sub)
        case State.Closed() =>
          val next = parent match
            case None => F.raiseError(new RuntimeException("root scope already closed"))
            case Some(p) => p.openWith(finalizer, trace)
          State.Closed() -> next
      .flatten

    /** Close this scope and all child scopes in LIFO order. Idempotent if already closed. */
    def close: F[Unit] = closeWith(PullTrace.silent)

    /** Same as [[close]], logging scope teardown and finalizer execution to `trace`. */
    def closeWith(trace: PullTrace): F[Unit] =
      state.modify:
        case State.Open(finalizer, subscopes) =>
          trace.log(s"Closing ${trace.scopeLabel(this.id)} (${subscopes.size} child scope(s))")
          val finalizers = (subscopes.reverseIterator.map(_.closeWith(trace.nested)) ++ Iterator(finalizer)).toList
          def go(rem: List[F[Unit]], error: Option[Throwable]): F[Unit] =
            rem match
              case Nil => error match
                case None =>
                  trace.log(s"Closed ${trace.scopeLabel(this.id)}")
                  F.unit(())
                case Some(t) =>
                  trace.log(s"Closed ${trace.scopeLabel(this.id)} with finalizer error ${trace.show(t)}")
                  F.raiseError(t)
              case hd :: tl => hd.attempt.flatMap(res => go(tl, error orElse res.toEither.swap.toOption))
          State.Closed() -> go(finalizers, None)
        case State.Closed() =>
          trace.log(s"${trace.scopeLabel(this.id)} already closed (no-op)")
          State.Closed() -> F.unit(())
      .flatten

    def findScope(target: Id): F[Option[Scope[F]]] =
      findThisOrSubScope(target).flatMap:
        case Some(s) => F.unit(Some(s))
        case None => parent match
          case Some(p) => p.findScope(target)
          case None => F.unit(None)

    def findThisOrSubScope(target: Id): F[Option[Scope[F]]] =
      if id == target then F.unit(Some(this))
      else state.get.flatMap:
        case State.Open(_, subscopes) =>
          def go(rem: List[Scope[F]]): F[Option[Scope[F]]] =
            rem match
              case Nil => F.unit(None)
              case hd :: tl => hd.findThisOrSubScope(target).flatMap:
                case Some(s) => F.unit(Some(s))
                case None => go(tl)
          go(subscopes.toList)
        case State.Closed() => F.unit(None)

  object Scope:
    enum State[F[_]]:
      case Open(finalizer: F[Unit], subscopes: Vector[Scope[F]]) extends State[F]
      case Closed() extends State[F]

    def root[F[_]](using F: MonadThrow[F]): Scope[F] =
      new Scope(None, new Id, Ref(State.Open(F.unit(()), Vector.empty)))

  /** Outcome of a single resource-aware step: carries the active [[Scope]] forward. */
  enum StepResult[F[_], +O, +R]:
    case Done(scope: Scope[F], result: R)
    case Out(scope: Scope[F], head: O, tail: Pull[F, O, R])
    def toUnconsResult: Either[R, (O, Pull[F, O, R])] = this match
      case Done(_, result) => Left(result)
      case Out(_, head, tail) => Right((head, tail))

  enum Pull[+F[_], +O, +R]:
    case Result[+R](result: R) extends Pull[Nothing, Nothing, R]
    case Output[+O](value: O) extends Pull[Nothing, O, Unit]
    case Eval[+F[_], R](action: F[R]) extends Pull[F, Nothing, R]
    case FlatMap[+F[_], X, +O, +R](
      source: Pull[F, O, X], f: X => Pull[F, O, R]) extends Pull[F, O, R]
    /**
     * Primitive stream `flatMap`: steps `source` in the active scope and runs `f(hd)` in
     * the scope returned by `Out` (keeping any resource opened by `source` alive while
     * `f(hd)` executes).
     */
    case FlatMapOutput[+F[_], O, +O2](
      source: Pull[F, O, Unit], f: O => Pull[F, O2, Unit]
    ) extends Pull[F, O2, Unit]
    case Uncons(source: Pull[F, O, R])
      extends Pull[F, Nothing, Either[R, (O, Pull[F, O, R])]]
    case Handle(
      source: Pull[F, O, R], handler: Throwable => Pull[F, O, R])
      extends Pull[F, O, R]
    case Error(t: Throwable) extends Pull[Nothing, Nothing, Nothing]
    /** Open a child scope with optional `finalizer` and run `source` inside it via [[WithScope]]. */
    case OpenScope(
      source: Pull[F, O, R], finalizer: Option[F[Unit]]
    ) extends Pull[F, O, R]
    /**
     * Run `source` inside `scopeId`, keeping `WithScope` on any emitted tail, and closing
     * the scope before returning to `returnScope` once `source` finishes or fails.
     */
    case WithScope(
      source: Pull[F, O, R], scopeId: Id, returnScope: Id
    ) extends Pull[F, O, R]

    /** Advance this pull by one step inside `scope`. */
    def step[F2[x] >: F[x], O2 >: O, R2 >: R](scope: Scope[F2])(
      using F: MonadThrow[F2]
    ): F2[StepResult[F2, O2, R2]] =
      stepWith[F2, O2, R2](scope, PullTrace.silent)

    /** Same as [[step]], emitting interpreter and scope-lifecycle events to `trace`. */
    def stepWith[F2[x] >: F[x], O2 >: O, R2 >: R](scope: Scope[F2], trace: PullTrace)(
      using F: MonadThrow[F2]
    ): F2[StepResult[F2, O2, R2]] =
      import StepResult.{Done, Out}
      trace.log(s"Step [${trace.scopeLabel(scope.id)}] ${trace.show(this)}")
      this match
        case Result(r) => F.unit(Done(scope, r))
        case Output(o) => F.unit(Out(scope, o, Pull.done))
        case Eval(action) =>
          if trace.isEnabled then
            action.attempt.flatMap:
              case Success(r) =>
                trace.log(s"Action returned ${trace.show(r)}")
                F.unit(Done(scope, r))
              case Failure(t) =>
                trace.log(s"Action failed with ${trace.show(t)}")
                F.raiseError(t)
          else
            action.map(r => Done(scope, r))
        case Uncons(source) =>
          source.stepWith(scope, trace.nested).map: s =>
            val obs = s.toUnconsResult
            trace.log(s"Uncons returns ${trace.show(obs)} as a result")
            Done(scope, obs.asInstanceOf[R2])
        case Handle(source, f) =>
          source match
            case Handle(s2, g) =>
              val next = s2.handleErrorWith(LabelledFunction.joined(g, f)(x => g(x).handleErrorWith(f)))
              trace.log(s"Reassociate handler → ${trace.show(next)}")
              next.stepWith(scope, trace)
            case other =>
              other.stepWith(scope, trace.nested).map:
                case Out(outScope, hd, tl) =>
                  trace.log("Keep the handler on the tail")
                  Out(outScope, hd, Handle(tl, f))
                case Done(doneScope, r) => Done(doneScope, r)
              .handleErrorWith: t =>
                val recovery = f(t)
                trace.log(s"Catch ${trace.show(t)} → recover with ${trace.show(recovery)}")
                recovery.stepWith(scope, trace)
        case Error(t) =>
          trace.log(s"Raise error ${trace.show(t)}")
          F.raiseError(t)
        case FlatMap(source, f) =>
          source match
            case FlatMap(s2, g) =>
              val next = s2.flatMap(LabelledFunction.joined(g, f)(x => g(x).flatMap(f)))
              trace.log(s"Reassociate → ${trace.show(next)}")
              next.stepWith(scope, trace)
            case other => other.stepWith(scope, trace.nested).flatMap:
              case Done(doneScope, r) =>
                val next = f(r)
                trace.log(s"Resume with ${trace.show(r)} → ${trace.show(next)}")
                next.stepWith(doneScope, trace)
              case Out(outScope, hd, tl) =>
                trace.log("Keep the continuation on the tail")
                F.unit(Out(outScope, hd, tl.flatMap(f)))
        case FlatMapOutput(source, f) =>
          source.stepWith(scope, trace.nested).flatMap:
            case Done(doneScope, r) => F.unit(Done(doneScope, r))
            case Out(outScope, hd, tl) =>
              // Run `f(hd)` inside `outScope` so any resource acquired by `source` stays open.
              trace.log(s"FlatMapOutput emits ${trace.show(hd)} in ${trace.scopeLabel(outScope.id)} → step inner stream")
              (f(hd) >> tl.flatMapOutput(f)).stepWith(outScope, trace)
        case OpenScope(source, finalizer) =>
          val finDesc = if finalizer.isDefined then "with finalizer" else "no finalizer"
          scope.openWith(finalizer.getOrElse(F.unit(())), trace).flatMap: subscope =>
            trace.log(s"OpenScope ($finDesc) → enter ${trace.scopeLabel(subscope.id)} (return to ${trace.scopeLabel(scope.id)})")
            WithScope(source, subscope.id, scope.id).stepWith(subscope, trace)
        case WithScope(source, scopeId, returnScopeId) =>
          scope.findScope(scopeId)
            .map(_.map(_ -> true).getOrElse(scope -> false))
            .flatMap:
              case (newScope, isOpen) =>
                // Close the scope named by `scopeId`, not the active `scope`: that one can belong
                // to an outer resource which is still in use, such as the writer in `convertAll`.
                // When `scopeId` is no longer open, there is nothing left to close.
                val closeNewScope =
                  if isOpen then newScope.closeWith(trace.nested) else F.unit(())
                source.stepWith(newScope, trace.nested).attempt.flatMap:
                  case Success(Out(outScope, hd, tl)) =>
                    trace.log(s"WithScope(${trace.scopeLabel(scopeId)}) emitted ${trace.show(hd)} → keep scope open on tail")
                    F.unit(Out(outScope, hd,
                              WithScope(tl, scopeId, returnScopeId)))
                  case Success(Done(outScope, r)) =>
                    scope.findScope(returnScopeId)
                      .map(_.getOrElse(outScope))
                      .flatMap: nextScope =>
                        trace.log(s"WithScope(${trace.scopeLabel(scopeId)}) done → close ${trace.scopeLabel(scopeId)}, return to ${trace.scopeLabel(nextScope.id)}")
                        closeNewScope.as(Done(nextScope, r))
                  case Failure(t) =>
                    trace.log(s"WithScope(${trace.scopeLabel(scopeId)}) failed (${trace.show(t)}) → close ${trace.scopeLabel(scopeId)} and rethrow")
                    closeNewScope.flatMap(_ => F.raiseError(t))

    /**
     * Traverse all outputs inside a fresh root [[Scope]], guaranteeing that the root scope
     * and every open child scope are closed whether the traversal succeeds or fails.
     */
    def fold[F2[x] >: F[x], R2 >: R, A](init: A)(f: (A, O) => A)(
      using F: MonadThrow[F2]
    ): F2[(R2, A)] =
      foldWith[F2, R2, A](PullTrace.silent)(init)(f)

    /** Same as [[fold]], logging steps, scope transitions, and teardown to `trace`. */
    def foldWith[F2[x] >: F[x], R2 >: R, A](trace: PullTrace)(init: A)(f: (A, O) => A)(
      using F: MonadThrow[F2]
    ): F2[(R2, A)] =
      val scope = Scope.root[F2]
      trace.log(s"Created root ${trace.scopeLabel(scope.id)}")
      def go(scope: Scope[F2], p: Pull[F2, O, R2], acc: A): F2[(R2, A)] =
        p.stepWith(scope, trace).flatMap:
          case StepResult.Done(doneScope, r) =>
            trace.log(s"Done(${trace.scopeLabel(doneScope.id)}, ${trace.show(r)}) → finish with ${trace.show((r, acc))}")
            F.unit((r, acc))
          case StepResult.Out(newScope, hd, tl) =>
            val nextAcc = f(acc, hd)
            trace.log(s"Out(${trace.scopeLabel(newScope.id)}, ${trace.show(hd)}, ${trace.show(tl)}) → accumulator ${trace.show(nextAcc)}")
            go(newScope, tl, nextAcc)
      go(scope, this, init).attempt.flatMap: res =>
        res match
          case Success(_) =>
            trace.log(s"Traversal finished → close root ${trace.scopeLabel(scope.id)}")
          case Failure(t) =>
            trace.log(s"Traversal failed (${trace.show(t)}) → close root ${trace.scopeLabel(scope.id)}")
        scope.closeWith(trace.nested).flatMap(_ => res.fold(F.raiseError, F.unit))

    /** Collect every emitted output into `F2[List[O2]]`. */
    def toList[F2[x] >: F[x]: MonadThrow, O2 >: O]: F2[List[O2]] =
      fold(List.newBuilder[O])((bldr, o) => bldr += o).map(_(1).result())

    /** Same as [[toList]], logging every step and scope lifecycle event to `trace`. */
    def toListWith[F2[x] >: F[x]: MonadThrow, O2 >: O](trace: PullTrace): F2[List[O2]] =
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

    inline def handleErrorWith[F2[x] >: F[x], O2 >: O, R2 >: R](
      inline handler: Throwable => Pull[F2, O2, R2]
    ): Pull[F2, O2, R2] =
      Handle(this, LabelledFunction.labelled(handler))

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

    given [F[_], O]: Monad[[x] =>> Pull[F, O, x]] with
      def unit[A](a: => A): Pull[F, O, A] = Result(a)
      extension [A](pa: Pull[F, O, A])
        def flatMap[B](f: A => Pull[F, O, B]): Pull[F, O, B] =
          pa.flatMap(f)
        override def map[B](f: A => B): Pull[F, O, B] =
          pa.map(f)

    extension [F[_], O](self: Pull[F, O, Unit])
      inline def flatMapOutput[O2](inline f: O => Pull[F, O2, Unit]): Pull[F, O2, Unit] =
        FlatMapOutput(self, LabelledFunction.labelled(f))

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

    def eval[F[_], O](fo: F[O]): Stream[F, O] =
      Pull.Eval(fo).flatMap(Pull.Output(_))

    def unfoldEval[F[_], O, R](init: R)(f: R => F[Option[(O, R)]]): Stream[F, O] =
      Pull.Eval(f(init)).flatMap:
        case None => Stream.empty
        case Some((o, r)) => Pull.Output(o) ++ unfoldEval(r)(f)

    def fromIterator[O](itr: Iterator[O]): Stream[Nothing1, O] =
      if itr.hasNext then Pull.Output(itr.next()) >> fromIterator(itr) else Pull.done

    def raiseError[F[_], O](t: Throwable): Stream[F, O] = Pull.Error(t)

    /**
     * Acquire a resource `R` lazily when demanded, open a child scope with `release(r)`
     * as its finalizer, and emit `r`. Use `flatMap` to consume `r` while the scope is live.
     */
    def resource[F[_], R](acquire: F[R])(release: R => F[Unit]): Stream[F, R] =
      Pull.Eval(acquire).flatMap(r => Pull.OpenScope(Pull.Output(r), Some(release(r))))

    extension [F[_], O](self: Stream[F, O])
      def toPull: Pull[F, O, Unit] = self

      def fold[A](init: A)(f: (A, O) => A)(using MonadThrow[F]): F[A] =
        self.fold(init)(f).map(_(1))

      def foldWith[A](trace: PullTrace)(init: A)(f: (A, O) => A)(using MonadThrow[F]): F[A] =
        self.foldWith(trace)(init)(f).map(_(1))

      def toList(using MonadThrow[F]): F[List[O]] =
        self.toList

      def toListWith(trace: PullTrace)(using MonadThrow[F]): F[List[O]] =
        self.toListWith(trace)

      def run(using MonadThrow[F]): F[Unit] =
        fold(())((_, _) => ()).map(_(1))

      def runWith(trace: PullTrace)(using MonadThrow[F]): F[Unit] =
        self.foldWith(trace)(())((_, _) => ()).map(_(1))

      def ++(that: => Stream[F, O]): Stream[F, O] =
        self >> that

      def repeat: Stream[F, O] =
        self.repeat

      /**
       * Emit at most `n` elements and wrap in `.scope` so any resources opened while
       * producing those `n` elements are released as soon as `take(n)` finishes.
       */
      def take(n: Int): Stream[F, O] =
        self.take(n).void.scope

      def filter(p: O => Boolean): Stream[F, O] =
        self.filter(p)

      def mapEval[O2](f: O => F[O2]): Stream[F, O2] =
        self.flatMapOutput(o => Stream.eval(f(o)))

      /** Switch to `handler(error)` when this stream fails. Traces show the handler's code. */
      inline def handleErrorWith(inline handler: Throwable => Stream[F, O]): Stream[F, O] =
        Stream.handleWith(self)(LabelledFunction.labelled(handler))

      /** [[handleErrorWith]] for a handler that is already labelled, or has no label. */
      def handleWith(handler: Throwable => Stream[F, O]): Stream[F, O] =
        Pull.Handle(self, handler)

      def onComplete(that: => Stream[F, O]): Stream[F, O] =
        handleErrorWith(t => that ++ raiseError(t)) ++ that

      def drain: Stream[F, Nothing] =
        self.flatMapOutput(o => Stream.empty)

      def scope: Stream[F, O] =
        Pull.OpenScope(self, None)

    extension [O](self: Stream[Nothing, O])
      def fold[A](init: A)(f: (A, O) => A): A = 
        (self: Stream[SyncTask, O]).fold(init)(f).resultOrThrow(1)

      def toList: List[O] =
        (self: Stream[SyncTask, O]).toList.resultOrThrow

    given [F[_]]: Monad[[x] =>> Stream[F, x]] with
      def unit[A](a: => A): Stream[F, A] = Pull.Output(a)
      extension [A](sa: Stream[F, A])
        def flatMap[B](f: A => Stream[F, B]): Stream[F, B] =
          sa.flatMapOutput(f)
        override def map[B](f: A => B): Stream[F, B] =
          sa.flatMapOutput(LabelledFunction.named("map")(a => Pull.Output(f(a))))

  type Pipe[F[_], -I, +O] = Stream[F, I] => Stream[F, O]

end Resources

object ResourcesExample:
  import iomonad.Task
  import scala.io.Source
  import scala.util.chaining.scalaUtilChainingOps
  import Resources.{Stream, Pipe}

  def file(path: String): Stream[Task, Source] =
    Stream.resource(Task(Source.fromFile(path)))(s => Task(s.close()))

  def lines(path: String): Stream[Task, String] =
    file(path).flatMap(LabelledFunction.named("read the lines") { source =>
      Stream.eval(Task(source.getLines()))
        .flatMap(LabelledFunction.labelled(iterator => Stream.fromIterator(iterator)))
    })

  val printLines: Stream[Task, Unit] = 
    lines("build.sbt").mapEval(line => Task(println(line)))

  import java.nio.file.{Files, Paths}

  def fileWriter(path: String): Stream[Task, BufferedWriter] =
    Stream.resource(Task(Files.newBufferedWriter(Paths.get(path))))(w => Task(w.close()))

  def writeLines(path: String): Pipe[Task, String, Unit] =
    lines => fileWriter(path).flatMap(LabelledFunction.named("write the lines") { writer =>
      lines.mapEval(line => Task:
        writer.write(line)
        writer.newLine
      )
    })

  def toCelsius(fahrenheit: Double): Double =
    (5.0 / 9.0) * (fahrenheit - 32.0)

  def trimmed[F[_]]: Pipe[F, String, String] =
    src => src.map(_.trim)

  def nonEmpty[F[_]]: Pipe[F, String, String] =
    _.filter(_.nonEmpty)

  def nonComment[F[_]]: Pipe[F, String, String] =
    src => src.filter(_.charAt(0) != '#')

  def asDouble[F[_]]: Pipe[F, String, Double] =
    src => src.flatMap(LabelledFunction.named("asDouble") { s =>
      s.toDoubleOption match
        case Some(d) => Stream(d)
        case None => Stream()
    })

  def convertToCelsius[F[_]]: Pipe[F, Double, Double] =
    src => src.map(toCelsius)

  def toString[F[_], A]: Pipe[F, A, String] =
    _.map(_.toString)

  val conversion: Pipe[Task, String, String] =
    trimmed andThen 
    nonEmpty andThen 
    nonComment andThen 
    asDouble andThen 
    convertToCelsius andThen
    toString

  // `labelled` and `named` only make the traces easier to read. See LabelledFunction.

  /** Convert one file of Fahrenheit readings into one file of Celsius readings. */
  def convert(
    inputFile: String, outputFile: String, trace: PullTrace = PullTrace.silent
  ): Task[Unit] =
    lines(inputFile).pipe(conversion).pipe(writeLines(outputFile)).runWith(trace)

  /** Convert every file listed in `inputFile`, writing all results into one `outputFile`. */
  def convertAll(
    inputFile: String, outputFile: String, trace: PullTrace = PullTrace.silent
  ): Task[Unit] =
    lines(inputFile)
      .flatMap(LabelledFunction.labelled(file => lines(file)))
      .pipe(conversion)
      .pipe(writeLines(outputFile))
      .runWith(trace)

  /** Convert every file listed in `inputFile`, writing each result to its own `.celsius` file. */
  def convertMultisink(inputFile: String, trace: PullTrace = PullTrace.silent): Task[Unit] =
    lines(inputFile)
      .flatMap(LabelledFunction.named("convert this file") { file =>
        lines(file).pipe(conversion).pipe(writeLines(file + ".celsius"))
      })
      .runWith(trace)
