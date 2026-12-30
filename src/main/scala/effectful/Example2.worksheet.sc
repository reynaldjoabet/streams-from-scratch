import java.util.concurrent.Executors
import effectful.EffectfulPulls.Stream
import iomonad.IO

val pool = Executors.newFixedThreadPool(2)
try
  var reads = 0
  def next = IO { reads += 1; reads }
  val source = Stream.eval(next).repeat
  val program = source.take(3).mapEval(n => IO(n * 10)).toList
  assert(reads == 0)
  assert(program.unsafeRunSync(pool) == List(10, 20, 30))
  assert(reads == 3)

  // run still performs the read, but discards its output.
  source.take(1).run.unsafeRunSync(pool)
  assert(reads == 4)
finally pool.shutdown()
