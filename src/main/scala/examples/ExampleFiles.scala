package examples

import java.nio.file.Files
import java.nio.file.Path

import scala.jdk.CollectionConverters.*

/**
  * Files of one example, in `target/trace-examples/<example>`. They stay there after the run, so you
  * can open them, and the next run overwrites them.
  */
final class ExampleFiles(example: String):

  private val directory = Files.createDirectories(Path.of("target", "trace-examples", example))

  def path(name: String): String = directory.resolve(name).toString

  /** Write `lines` to the file `name` and return its path. */
  def write(name: String)(lines: String*): String =
    Files.write(directory.resolve(name), lines.asJava).toString

  def read(name: String): List[String] =
    Files.readAllLines(directory.resolve(name)).asScala.toList
