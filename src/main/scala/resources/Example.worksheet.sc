import java.util.concurrent.Executors
import iomonad.Task
import resources.Resources.Stream

val pool = Executors.newFixedThreadPool(2)
try
  var events = List.empty[String]
  def source = Stream.resource(Task {
    events = events :+ "open"
    7
  })(_ => Task { events = events :+ "close" })

  assert(source.take(0).toList.unsafeRunSync(pool).isEmpty)
  assert(events.isEmpty)
  assert(source.take(1).toList.unsafeRunSync(pool) == List(7))
  assert(events == List("open", "close"))

  events = Nil
  val failure = new RuntimeException("read failed")
  val failed = source.mapEval(_ => Task.raiseError[Int](failure))
  assert(failed.run.unsafeAttemptRunSync(pool) == scala.util.Failure(failure))
  assert(events == List("open", "close"))

  events = Nil
  assert(source.drain.toList.unsafeRunSync(pool).isEmpty)
  assert(events == List("open", "close"))
finally pool.shutdown()
