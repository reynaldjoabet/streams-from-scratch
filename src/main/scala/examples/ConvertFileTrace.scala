package examples

import java.util.concurrent.ExecutorService

import resources.ResourcesExample
import tracing.PullTrace

/**
  * Example 9: Converts one file into another, one line at a time.
  *
  * Two resources are open at once. The writer opens first, because the pipe asks for the input only
  * when it has somewhere to write. Watch which of the two is closed first.
  *
  * Run it alone: `sbt 'runMain examples.ConvertFileTrace'`
  */
object ConvertFileTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val files   = ExampleFiles("ConvertFileTrace")
    val input   = files.write("fahrenheit.txt")("# readings", "32", "212")
    val trace   = PullTrace.console
    val program = ResourcesExample.convert(input, files.path("celsius.txt"), trace)
    trace.log("Run Task")
    program.unsafeRunSync(pool)
    assert(files.read("celsius.txt") == List("0.0", "100.0"))
