package examples

import java.util.concurrent.ExecutorService

import resources.ResourcesExample
import tracing.PullTrace

/**
  * Example 11: Converts every file named in a list, writing each result to a file of its own.
  *
  * Unlike example 10, a new writer is opened for each listed file.
  *
  * Run it alone: `sbt 'runMain examples.ConvertMultisinkTrace'`
  */
object ConvertMultisinkTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val files   = ExampleFiles("ConvertMultisinkTrace")
    val list    = files.write("files.txt")(
      files.write("monday.txt")("32"),
      files.write("tuesday.txt")("212")
    )
    val trace   = PullTrace.console
    val program = ResourcesExample.convertMultisink(list, trace)
    trace.log("Run Task")
    program.unsafeRunSync(pool)
    assert(files.read("monday.txt.celsius") == List("0.0"))
    assert(files.read("tuesday.txt.celsius") == List("100.0"))
