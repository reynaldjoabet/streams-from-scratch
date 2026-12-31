import java.util.concurrent.Executors
import scala.util.Failure
import iomonad.Task
import errorhandling.ErrorHandling.Stream
import tracing.PullTrace

val pool = Executors.newFixedThreadPool(2)
try
  // 1. Mid-stream recovery: outputs emitted before the failure stay delivered;
  //    the handler stays attached to the tail and catches the later error.
  val failure = new IllegalArgumentException("invalid reading")
  val source = Stream.eval(Task.now(1)) ++ Stream.raiseError[Task, Int](failure)
  val recovered = source.handleErrorWith(_ => Stream.eval(Task.now(-1)))
  assert(recovered.toListWith(PullTrace.console).unsafeRunSync(pool) == List(1, -1))

  // 2. Unhandled errors propagate out of Task as Failure(...).
  assert(source.toList.unsafeAttemptRunSync(pool) == Failure(failure))

  // 3. onComplete runs cleanup on normal finish or failure,
  //    but is skipped if a consumer stops early with take(1) —
  //    which motivates Stage 4 (Resources.Scope).
  var cleaned = false
  val withOnComplete =
    (Stream.eval(Task.now(1)) ++ Stream.eval(Task.now(2)))
      .onComplete(Stream.eval(Task { cleaned = true; 0 }).drain)
  assert(withOnComplete.take(1).toList.unsafeRunSync(pool) == List(1))
  assert(!cleaned)
finally pool.shutdown()
