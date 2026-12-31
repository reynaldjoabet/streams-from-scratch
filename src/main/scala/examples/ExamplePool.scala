package examples

import java.util.concurrent.Executors
import java.util.concurrent.ExecutorService

/** Thread pool for examples that run effects. It is shut down when the example ends. */
object ExamplePool:

  def use(example: ExecutorService => Unit): Unit =
    val pool = Executors.newFixedThreadPool(2)
    try example(pool)
    finally pool.shutdown()
