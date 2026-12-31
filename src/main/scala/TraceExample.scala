import java.util.concurrent.Executors

import scala.util.Failure

import iomonad.IO
import iomonad.Task
import tracing.PullTrace

/**
  * Guided, runnable trace tour across all four stream stages:
  *   1. Pure pull basics & FlatMap reassociation ([[simple.SimplePulls]])
  *   2. Demand-driven pull: filter + take ([[effectful.EffectfulPulls]], pure)
  *   3. Build-time vs run-time & uncons boundary ([[effectful.EffectfulPulls]], IO)
  *   4. Infinite effectful stream stopped by take ([[effectful.EffectfulPulls]], IO)
  *   5. Error propagation & mid-stream recovery ([[errorhandling.ErrorHandling]], Task)
  *   6. Resource scopes: early stop & failure ([[resources.Resources]], Task)
  *
  * Run all examples: `sbt 'runMain TraceExample'` Run a single example:
  * `sbt 'runMain TraceExample 5'`
  */
object TraceExample:

  def main(args: Array[String]): Unit =
    val selected: Set[Int] =
      if args.isEmpty then Set(1, 2, 3, 4, 5, 6)
      else args.flatMap(_.toIntOption).toSet

    require(
      selected.nonEmpty && selected.subsetOf(Set(1, 2, 3, 4, 5, 6)),
      "Pass example numbers between 1 and 6 (or no arguments to run all)."
    )

    val pool = Executors.newFixedThreadPool(2)
    try
      var first                                               = true
      def section(n: Int, title: String)(body: => Unit): Unit =
        if selected.contains(n) then
          if !first then println()
          first = false
          println(s"$n. $title")
          body

      section(1, "Two outputs and a separate result (SimplePulls)")(pureOutputsAndReassociation())
      section(2, "Demand-driven pull: filter before take stops early (EffectfulPulls, pure)")(
        demandDrivenFilterTake()
      )
      section(3, "One IO read, inspected with uncons (EffectfulPulls)")(unconsSingleRead(pool))
      section(4, "Infinite IO source stopped by take(2) (EffectfulPulls)")(
        infiniteSourceStoppedByTake(pool)
      )
      section(5, "Mid-stream failure and recovery with Handle (ErrorHandling)")(
        errorRecoveryTrace(pool)
      )
      section(6, "Resource scopes: early termination and failure cleanup (Resources)")(
        resourceScopesTrace(pool)
      )
    finally pool.shutdown()

  /**
    * Example 1: Shows how `>>` builds left-nested `FlatMap`s, how the interpreter reassociates them
    * before stepping, how continuations stay attached to the tail, and how emitted outputs (2, 4)
    * are kept separate from the terminal result ("done").
    */
  private def pureOutputsAndReassociation(): Unit =
    import simple.SimplePulls.Pull
    val numbers  = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
    val observed = numbers.foldWith(PullTrace.console)(0)(_ + _)
    assert(observed == ("done", 6) && observed == numbers.fold(0)(_ + _))

  /**
    * Example 2: Shows pull-based demand in action.
    *
    * `Stream(1, 2, 3, 4, 5, 6).filter(_ % 2 == 0).take(2)` pulls 1 (rejected), 2 (emitted, budget 2
    * -> 1), 3 (rejected), 4 (emitted, budget 1 -> 0). Once budget reaches 0, `take(0)` immediately
    * returns `Result(None)` — notice in the trace that 5 and 6 are NEVER stepped!
    */
  private def demandDrivenFilterTake(): Unit =
    import effectful.EffectfulPulls.Stream
    val pipeline = Stream(1, 2, 3, 4, 5, 6).filter(_ % 2 == 0).take(2)
    val observed = pipeline.toListWith(PullTrace.console)
    assert(observed == List(2, 4) && observed == pipeline.toList)

  /**
    * Example 3: Distinguishes description time (assembling the IO) from execution time (running the
    * IO), and shows `Uncons` packaging an inner observation as a result.
    */
  private def unconsSingleRead(pool: java.util.concurrent.ExecutorService): Unit =
    import effectful.EffectfulPulls.Pull
    def check(trace: PullTrace): Unit =
      var reads   = 0
      var resumes = 0
      val read    = IO { reads += 1; 7 }
      val source  = Pull
        .Eval(read)
        .flatMap { n =>
          resumes += 1
          Pull.Output(n)
        }
      val first = source
        .uncons
        .flatMap:
          case Left(_)          => Pull.done
          case Right((head, _)) => Pull.Output(head * 10)
      val program: IO[(Unit, Int)] = first.foldWith(trace)(0)(_ + _)
      assert(reads == 0 && resumes == 0)
      trace.log("Run IO")
      assert(program.unsafeRunSync(pool) == ((), 70))
      assert(reads == 1 && resumes == 1)
    check(PullTrace.silent)
    check(PullTrace.console)

  /**
    * Example 4: Shows an infinite effectful stream (`repeat`) driven strictly by downstream demand
    * (`take(2)`). Exactly two IO reads execute; the third read never happens.
    */
  private def infiniteSourceStoppedByTake(pool: java.util.concurrent.ExecutorService): Unit =
    import effectful.EffectfulPulls.Stream
    var reads   = 0
    val read    = IO { reads += 1; reads }
    val trace   = PullTrace.console
    val program = Stream.eval(read).repeat.map(_ * 10).take(2).toListWith(trace)
    assert(reads == 0)
    trace.log("Run IO")
    val values = program.unsafeRunSync(pool)
    assert(values == List(10, 20) && reads == 2)

  /**
    * Example 5: Shows how `Handle` emits `1`, keeps the handler wrapped around the remaining tail
    * (`Handle(tl, <handler>)`), catches the failure on the next step, and switches cleanly to the
    * recovery stream (`-1`).
    */
  private def errorRecoveryTrace(pool: java.util.concurrent.ExecutorService): Unit =
    import errorhandling.ErrorHandling.Stream
    val failure   = new IllegalArgumentException("invalid reading")
    val source    = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](failure)
    val recovered = source.handleErrorWith(_ => Stream.eval(Task.now(-1)))
    val trace     = PullTrace.console
    val program   = recovered.toListWith(trace)
    trace.log("Run Task")
    val values = program.unsafeRunSync(pool)
    assert(values == List(1, -1))

  /**
    * Example 6: Shows lexical resource scopes in two scenarios: 6a. Early stop via `take(1)`:
    * `scope#2` stays open while `10` is emitted, `20` is never pulled, and `take`'s scope closes
    * `scope#2` (running `close`) immediately. 6b. Failure mid-use: an effect fails after
    * acquisition, and scope teardown still runs `close` before propagating the original exception.
    */
  private def resourceScopesTrace(pool: java.util.concurrent.ExecutorService): Unit =
    import resources.Resources.Stream

    println("6a. Early termination with take(1)")
    locally:
      val events  = scala.collection.mutable.ListBuffer.empty[String]
      val trace   = PullTrace.console
      def acquire = Task {
        events += "open"
        trace.log("Resource event: open")
        List(10, 20)
      }
      def release(xs: List[Int]) = Task {
        events += "close"
        trace.log("Resource event: close")
      }
      val pipeline =
        Stream.resource(acquire)(release).flatMap(xs => Stream.fromList(xs)).take(1)
      val program = pipeline.toListWith(trace)
      assert(events.isEmpty)
      trace.log("Run Task")
      val values = program.unsafeRunSync(pool)
      assert(values == List(10) && events.toList == List("open", "close"))

    println("\n6b. Failure during consumption")
    locally:
      val events  = scala.collection.mutable.ListBuffer.empty[String]
      val trace   = PullTrace.console
      val boom    = new RuntimeException("bad sensor reading")
      def acquire = Task {
        events += "open"
        trace.log("Resource event: open")
        7
      }
      def release(n: Int) = Task {
        events += "close"
        trace.log("Resource event: close")
      }
      val failing =
        Stream.resource(acquire)(release).mapEval(_ => Task.raiseError[Int](boom))
      val program = failing.toListWith(trace)
      assert(events.isEmpty)
      trace.log("Run Task")
      val result = program.unsafeAttemptRunSync(pool)
      assert(result == Failure(boom) && events.toList == List("open", "close"))
