package examples

import java.util.concurrent.ExecutorService

import iomonad.IO
import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 3: Distinguishes description time (assembling the IO) from execution time (running the
  * IO), and shows `Uncons` packaging an inner observation as a result.
  *
  * Run it alone: `sbt 'runMain examples.UnconsReadTrace'`
  */
object UnconsReadTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import effectful.EffectfulPulls.Pull
    def check(trace: PullTrace): Unit =
      var reads   = 0
      var resumes = 0
      val read    = IO { reads += 1; 7 }
      val source  = Pull
        .Eval(read)
        .flatMap(LabelledFunction.named("emit the reading") { n =>
          resumes += 1
          Pull.Output(n)
        })
      val first = source
        .uncons
        .flatMap(LabelledFunction.named("emit head * 10") {
          case Left(_)          => Pull.done
          case Right((head, _)) => Pull.Output(head * 10)
        })
      val program: IO[(Unit, Int)] = first.foldWith(trace)(0)(_ + _)
      assert(reads == 0 && resumes == 0)
      trace.log("Run IO")
      assert(program.unsafeRunSync(pool) == ((), 70))
      assert(reads == 1 && resumes == 1)
    check(PullTrace.silent)
    check(PullTrace.console)
