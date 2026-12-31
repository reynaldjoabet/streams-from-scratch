package examples

import java.util.concurrent.ExecutorService

import tracing.LabelledFunction
import tracing.PullTrace

/**
  * Example 26: One resource is used inside another, like a transaction inside a connection.
  *
  * The inner scope is a child of the outer one, so it is closed first.
  *
  * Run it alone: `sbt 'runMain examples.NestedResourcesTrace'`
  */
object NestedResourcesTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val trace            = PullTrace.console
    val exampleResources = ExampleResources(trace)
    val program = exampleResources
      .open("connection")
      .flatMap(LabelledFunction.labelled(_ => exampleResources.open("transaction")))
      .toListWith(trace)
    trace.log("Run Task")
    assert(program.unsafeRunSync(pool) == List("transaction"))
    assert(exampleResources.events ==
      List("open connection", "open transaction", "close transaction", "close connection"))
