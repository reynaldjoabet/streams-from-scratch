package tracing

import scala.quoted.*

/**
 * A function that remembers what it does, so a trace can print `<then tl.take(n - 1)>`
 * where a plain function could only be shown as `<continue>`.
 *
 * A compiled function doesn't keep its source text, so [[LabelledFunction.labelled]] is a macro
 * that saves the text while compiling. It turns the function literal itself into a
 * `LabelledFunction` instead of wrapping it: a label costs no extra object or stack frame.
 */
abstract class LabelledFunction[-A, +B] extends (A => B):
  /** Short description for traces. `depth` limits how many joined functions are described. */
  def label(depth: Int): String

object LabelledFunction:
  private val MaxLabelLength = 48

  /** Description of any function: its label, or `otherwise` when it has none. */
  def describe(function: Any, depth: Int, otherwise: String): String =
    function match
      case _ if depth <= 0                  => "…"
      case labelled: LabelledFunction[?, ?] => labelled.label(depth)
      case _                                => otherwise

  /**
   * Label a function literal with its source code when that is short, and otherwise with the
   * name of the method it is written in (`take`, `filter`, `count.go`).
   *
   * A function that is already a value (`flatMap(f)`) is passed on unchanged, so it keeps the
   * label it got where it was written.
   */
  inline def labelled[A, B](inline function: A => B): A => B =
    ${ labelledImpl[A, B]('function) }

  /** Label a function literal with a fixed name, for operators whose code says little (`map`). */
  inline def named[A, B](inline name: String)(inline function: A => B): A => B =
    ${ namedImpl[A, B]('name, 'function) }

  /** The function `_ => next`, labelled `then <source code of next>`. */
  inline def andThenRun[A, B](inline next: B): A => B =
    ${ andThenRunImpl[A, B]('next) }

  /**
   * Label the function that joins `first` and `second` when nested `FlatMap`s are
   * reassociated: `first; second`.
   */
  inline def joined[A, B](first: Any, second: Any)(inline function: A => B): A => B =
    ${ joinedImpl[A, B]('first, 'second, 'function) }

  private def labelledImpl[A: Type, B: Type](function: Expr[A => B])(using Quotes): Expr[A => B] =
    import quotes.reflect.*

    def isLiteral(term: Term): Boolean = withoutWrappers(term) match
      case Lambda(_, _) => true
      case _            => false

    if isLiteral(function.asTerm) then
      val text = shortSource(function.asTerm).getOrElse(enclosingMethod)
      namedImpl(Expr(text), function)
    else function

  private def namedImpl[A: Type, B: Type](
    name: Expr[String], function: Expr[A => B]
  )(using Quotes): Expr[A => B] =
    '{
      new LabelledFunction[A, B]:
        def apply(value: A): B        = ${ Expr.betaReduce('{ $function(value) }) }
        def label(depth: Int): String = $name
    }

  private def andThenRunImpl[A: Type, B: Type](next: Expr[B])(using Quotes): Expr[A => B] =
    import quotes.reflect.*
    val text = "then " + shortSource(next.asTerm).getOrElse(s"the rest of $enclosingMethod")
    '{
      new LabelledFunction[A, B]:
        def apply(value: A): B        = $next
        def label(depth: Int): String = ${ Expr(text) }
    }

  private def joinedImpl[A: Type, B: Type](
    first: Expr[Any], second: Expr[Any], function: Expr[A => B]
  )(using Quotes): Expr[A => B] =
    '{
      val firstFunction  = $first
      val secondFunction = $second
      new LabelledFunction[A, B]:
        def apply(value: A): B = ${ Expr.betaReduce('{ $function(value) }) }
        def label(depth: Int): String =
          describe(firstFunction, depth - 1, "continue") + "; " +
            describe(secondFunction, depth - 1, "continue")
    }

  /** Source code of `term`, when it is on one line and short enough to read inside a trace. */
  private def shortSource(using Quotes)(term: quotes.reflect.Term): Option[String] =
    import quotes.reflect.*
    withoutWrappers(term).pos.sourceCode
      .map(_.trim)
      .filter(text => text.nonEmpty && !text.contains('\n') && text.length <= MaxLabelLength)

  /** The code as it was written, without what the compiler adds when it inlines a call. */
  private def withoutWrappers(using Quotes)(term: quotes.reflect.Term): quotes.reflect.Term =
    import quotes.reflect.*
    term match
      // `None` is an inlined argument. `Some` is a call to another inline method: stop there,
      // because its body is the source code of that method and not of the call.
      case Inlined(None, _, body) => withoutWrappers(body)
      case Typed(body, _)         => withoutWrappers(body)
      case Block(Nil, body)       => withoutWrappers(body)
      // Inlining across an opaque type (`Stream`) adds this cast.
      case TypeApply(Select(body, "$asInstanceOf$"), _) => withoutWrappers(body)
      case other                                        => other

  /** Name of the method around the call, such as `take`, or `count.go` for a local method. */
  private def enclosingMethod(using Quotes): String =
    import quotes.reflect.*
    val names = Iterator
      .iterate(Symbol.spliceOwner)(_.owner)
      .takeWhile(symbol => !symbol.isNoSymbol && !symbol.isClassDef)
      .filter(symbol => symbol.isDefDef && !symbol.isAnonymousFunction)
      .filterNot(symbol => symbol.flags.is(Flags.Synthetic) || symbol.name.contains("$"))
      .map(_.name)
      .toList
    if names.isEmpty then "continue" else names.reverse.mkString(".")
