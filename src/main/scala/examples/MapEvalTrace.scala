package examples

import java.util.concurrent.ExecutorService

import iomonad.IO
import tracing.PullTrace

/**
  * Example 21: `mapEval` runs one effect for each element.
  *
  * Elements go through the whole pipeline one by one: read 1, save 1, read 2, save 2. The stream never
  * reads everything first.
  *
  * Run it alone: `sbt 'runMain examples.MapEvalTrace'`
  */
object MapEvalTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    import effectful.EffectfulPulls.Stream
    var events = List.empty[String]
    val trace  = PullTrace.console
    def record(event: String): Unit =
      events = events :+ event
      trace.log(s"Event: $event")
    def read(n: Int): IO[Int]  = IO { record(s"read $n"); n }
    def save(n: Int): IO[Unit] = IO(record(s"save $n"))
    val program = (Stream.eval(read(1)) ++ Stream.eval(read(2))).mapEval(save).toListWith(trace)
    trace.log("Run IO")
    assert(program.unsafeRunSync(pool) == List((), ()))
    assert(events == List("read 1", "save 1", "read 2", "save 2"))
