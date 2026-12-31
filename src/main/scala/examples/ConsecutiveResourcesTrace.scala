package examples

import java.util.concurrent.ExecutorService

import tracing.PullTrace

/**
  * Example 27: Two resources are used one after the other with `++`.
  *
  * The first is closed before the second is opened, so only one is open at any time.
  *
  * Run it alone: `sbt 'runMain examples.ConsecutiveResourcesTrace'`
  */
object ConsecutiveResourcesTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    val program = (exampleResources.open("first") ++ exampleResources.open("second")).toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool) == List("first", "second"))
    assert(exampleResources.events == List("open first", "close first", "open second", "close second"))
