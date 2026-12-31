package tracing

import java.util.IdentityHashMap

/**
 * Lightweight, opt-in execution tracer scoped to a single pull interpretation.
 *
 * Design goals:
 *   - No global mutable flags or thread-local state: pass [[PullTrace.silent]] for
 *     normal execution or [[PullTrace.console]] / `PullTrace(callback)` to observe a run.
 *   - Indentation reflects nested interpreter calls (for example, `FlatMap` stepping its
 *     source, `Uncons` stepping an inner pull, or a parent scope closing child scopes).
 *   - Formatting via [[show]] only inspects already-constructed AST data and never invokes
 *     continuations or suspended effects (`<action>`), so tracing does not alter evaluation
 *     order or trigger extra side effects.
 *   - Continuations are printed as `<label>`, where the label is their source code or the
 *     operator they belong to (see [[LabelledFunction]]), or `<continue>` when they have none.
 */
final class PullTrace private (
  sink: Option[String => Unit],
  indent: String,
  scopes: PullTrace.ScopeRegistry
):
  /** True when this trace has an active log sink (false for [[PullTrace.silent]]). */
  def isEnabled: Boolean = sink.isDefined

  /**
   * Emit one indented log line. This is inlined to `if isEnabled then emit(message)`, so silent
   * runs neither build the message nor allocate a closure for it.
   */
  inline def log(inline message: String): Unit =
    if isEnabled then emit(message)

  /** Write a message that is already built. Use [[log]], which skips building it when silent. */
  def emit(message: String): Unit =
    sink.foreach(write => write(indent + message))

  /** Return a child tracer indented two spaces deeper, sharing the same sink and scope IDs. */
  def nested: PullTrace =
    if sink.isEmpty then this else new PullTrace(sink, indent + "  ", scopes)

  /**
   * Assign a deterministic, human-readable label (`scope#0`, `scope#1`, ...) to a scope
   * identity object for the duration of this traced run.
   */
  def scopeLabel(id: AnyRef): String = scopes.label(id)

  /** Render an AST node, observation, or value cleanly without forcing thunks or effects. */
  def show(value: Any): String =
    PullTrace.render(value, depth = 10, scopeLabel = Some(scopes.label))

object PullTrace:
  private final class ScopeRegistry:
    private val ids = new IdentityHashMap[AnyRef, String]()
    private var next = 0

    def label(id: AnyRef): String = synchronized:
      val existing = ids.get(id)
      if existing != null then existing
      else
        val assigned = s"scope#$next"
        next += 1
        ids.put(id, assigned)
        assigned

  /** No-op tracer used by ordinary `step`, `fold`, and `toList` calls. */
  val silent: PullTrace = new PullTrace(None, "", new ScopeRegistry)

  /** Build a tracer that sends every formatted line to `write`. */
  def apply(write: String => Unit): PullTrace =
    new PullTrace(Some(write), "", new ScopeRegistry)

  /** Convenience tracer that prints every line to standard output. */
  def console: PullTrace = apply(line => println(line))

  /**
   * Render a value without running continuations or suspended effects.
   * Limits recursion depth so deeply nested or cyclic structures stay readable.
   */
  def show(value: Any): String = render(value, depth = 10, scopeLabel = None)

  private def render(
    value: Any,
    depth: Int,
    scopeLabel: Option[AnyRef => String]
  ): String =
    if depth == 0 then "…"
    else value match
      // Match collections before Function1 because Scala's List/Seq/Set/Map extend Function1.
      case xs: List[?] =>
        xs.map(x => render(x, depth - 1, scopeLabel)).mkString("List(", ", ", ")")
      case xs: Vector[?] =>
        xs.map(x => render(x, depth - 1, scopeLabel)).mkString("Vector(", ", ", ")")
      case xs: Iterable[?] =>
        xs.map(x => render(x, depth - 1, scopeLabel)).mkString(xs.getClass.getSimpleName + "(", ", ", ")")
      case function: Function1[?, ?] =>
        s"<${LabelledFunction.describe(function, depth, otherwise = "continue")}>"
      case t: Throwable =>
        val msg = Option(t.getMessage).filter(_.nonEmpty).map(m => s": $m").getOrElse("")
        s"${t.getClass.getSimpleName}$msg"
      case p: Product if p.productPrefix == "Eval" =>
        "Eval(<action>)"
      case p: Product if p.productPrefix == "Handle" && p.productArity == 2 =>
        val handler = LabelledFunction.describe(p.productElement(1), depth, otherwise = "handler")
        s"Handle(${render(p.productElement(0), depth - 1, scopeLabel)}, <$handler>)"
      case p: Product if p.productPrefix == "OpenScope" && p.productArity == 2 =>
        val src = render(p.productElement(0), depth - 1, scopeLabel)
        val fin = p.productElement(1) match
          case Some(_) => "Some(<finalizer>)"
          case None    => "None"
          case other   => render(other, depth - 1, scopeLabel)
        s"OpenScope($src, $fin)"
      case p: Product if p.productPrefix == "WithScope" && p.productArity == 3 =>
        val src = render(p.productElement(0), depth - 1, scopeLabel)
        val active = formatId(p.productElement(1), scopeLabel)
        val ret = formatId(p.productElement(2), scopeLabel)
        s"WithScope($src, $active → $ret)"
      case p: Product if p.productArity == 0 =>
        p.productPrefix
      case p: Product =>
        val name = if p.productPrefix == "Tuple2" then "" else p.productPrefix
        p.productIterator
          .map(x => render(x, depth - 1, scopeLabel))
          .mkString(name + "(", ", ", ")")
      case s: String => "\"" + s + "\""
      case other     => String.valueOf(other)

  private def formatId(value: Any, scopeLabel: Option[AnyRef => String]): String =
    (value, scopeLabel) match
      case (ref: AnyRef, Some(labelOf)) => labelOf(ref)
      case (other, _)                   => String.valueOf(other)
