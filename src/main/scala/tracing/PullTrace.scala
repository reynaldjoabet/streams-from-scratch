package tracing

/** A trace belongs to one interpretation. No global switch or thread-local state. */
final class PullTrace private (sink: Option[String => Unit], indent: String):
  def log(message: => String): Unit = sink.foreach(write => write(indent + message))
  def nested: PullTrace =
    if sink.isEmpty then this else new PullTrace(sink, indent + "  ")

object PullTrace:
  val silent = new PullTrace(None, "")
  def apply(write: String => Unit): PullTrace = new PullTrace(Some(write), "")
  val console = apply(line => println(line))

  // Only inspect stored data. Never apply a continuation or evaluate a suspended action.
  def show(value: Any): String =
    def render(v: Any, depth: Int): String =
      if depth == 0 then "…"
      else v match
        case _: Function1[?, ?] => "<continue>"
        case p: Product if p.productPrefix == "Eval" => "Eval(<action>)"
        case p: Product if p.productArity == 0 => p.productPrefix
        case p: Product =>
          val name = if p.productPrefix == "Tuple2" then "" else p.productPrefix
          p.productIterator.map(x => render(x, depth - 1)).mkString(name + "(", ", ", ")")
        case s: String => "\"" + s + "\""
        case other => String.valueOf(other)
    render(value, 10)
