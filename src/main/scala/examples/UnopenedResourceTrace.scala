package examples

import java.util.concurrent.ExecutorService

import tracing.PullTrace

/**
  * Example 28: `take(0)` asks for nothing, so the resource is never opened.
  *
  * A resource is only a description until someone asks for its first element.
  *
  * Run it alone: `sbt 'runMain examples.UnopenedResourceTrace'`
  */
object UnopenedResourceTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    val program = exampleResources.open("file").take(0).toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool).isEmpty)
    assert(exampleResources.events.isEmpty)
