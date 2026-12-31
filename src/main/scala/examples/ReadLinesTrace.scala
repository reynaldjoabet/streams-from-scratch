package examples

import java.util.concurrent.ExecutorService

import iomonad.Task
import resources.ResourcesExample
import tracing.PullTrace

/**
  * Example 7: Reads a file line by line and prints each line.
  *
  * Predict where the file is opened, when each line is read, and when the file is closed.
  *
  * Run it alone: `sbt 'runMain examples.ReadLinesTrace'`
  */
object ReadLinesTrace:

  def main(args: Array[String]): Unit = ExamplePool.use(run)

  def run(pool: ExecutorService): Unit =
    val files   = ExampleFiles("ReadLinesTrace")
    val input   = files.write("input.txt")("first line", "second line")
    var printed = List.empty[String]
    val trace   = PullTrace.console
    val program = ResourcesExample
      .lines(input)
      .mapEval { line =>
        Task {
          printed = printed :+ line
          println(s"Printed: $line")
        }
      }
      .runWith(trace)
    assert(printed.isEmpty)
    trace.log("Run Task")
    program.unsafeRunSync(pool)
    assert(printed == List("first line", "second line"))
