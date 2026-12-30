import tracing.PullTrace
import java.util.concurrent.Executors
import iomonad.IO

object TraceExample:
  def main(args: Array[String]): Unit =
    println("1. Two outputs and a separate result")
    locally:
      import simple.SimplePulls.Pull
      val numbers = Pull.Output(2) >> Pull.Output(4) >> Pull.Result("done")
      val observed = numbers.foldWith(PullTrace.console)(0)(_ + _)
      assert(observed == ("done", 6) && observed == numbers.fold(0)(_ + _))

    println("\n2. One read, inspected with uncons")
    val pool = Executors.newFixedThreadPool(2)
    try
      import effectful.EffectfulPulls.Pull
      def check(trace: PullTrace): Unit =
        var reads = 0
        var resumes = 0
        val read = IO { reads += 1; 7 }
        val source = Pull.Eval(read).flatMap { n =>
          resumes += 1
          Pull.Output(n)
        }
        val first = source.uncons.flatMap:
          case Left(_) => Pull.done
          case Right((head, _)) => Pull.Output(head * 10)
        val program: IO[(Unit, Int)] = first.foldWith(trace)(0)(_ + _)
        assert(reads == 0 && resumes == 0)
        trace.log("Run IO")
        assert(program.unsafeRunSync(pool) == ((), 70))
        assert(reads == 1 && resumes == 1)
      check(PullTrace.silent)
      check(PullTrace.console)
    finally pool.shutdown()
