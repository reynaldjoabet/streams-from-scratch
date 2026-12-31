package examples

import java.util.concurrent.ExecutorService

import resources.ResourcesExample
import tracing.PullTrace

/**
  * Example 10: Converts every file named in a list, writing all results into one file.
  *
  * Compare the scopes with example 11: here there is one writer for the whole run, and one reader for
  * each listed file.
  *
  * Run it alone: `sbt 'runMain examples.ConvertAllTrace'`
  */
object ConvertAllTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val files   = ExampleFiles("ConvertAllTrace")
    val list    = files.write("files.txt")(
      files.write("monday.txt")("32"),
      files.write("tuesday.txt")("212")
    )
    val trace   = PullTrace.console
    val program = ResourcesExample.convertAll(list, files.path("celsius.txt"), trace)
    trace.log("Run Task")
    program.unsafeRunSync(pool)
    assert(files.read("celsius.txt") == List("0.0", "100.0"))
