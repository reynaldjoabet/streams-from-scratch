import examples.*

/**
  * Guided, runnable trace tour across all four stream stages:
  *   1. Pure pull basics & FlatMap reassociation ([[simple.SimplePulls]])
  *   2. Demand-driven pull: filter + take ([[effectful.EffectfulPulls]], pure)
  *   3. Build-time vs run-time & uncons boundary ([[effectful.EffectfulPulls]], IO)
  *   4. Infinite effectful stream stopped by take ([[effectful.EffectfulPulls]], IO)
  *   5. Error propagation & mid-stream recovery ([[errorhandling.ErrorHandling]], Task)
  *   6. Resource scopes: early stop & failure ([[resources.Resources]], Task)
  *
  * Run all examples: `sbt 'runMain TraceExample'` Run a single example:
  * `sbt 'runMain TraceExample 5'`
  *
  * Each example is also a program of its own in the `examples` package:
  * `sbt 'runMain examples.ErrorRecoveryTrace'`.
  */
object TraceExample:

  def main(args: Array[String]): Unit =
    val selected: Set[Int] =
      if args.isEmpty then Set(1, 2, 3, 4, 5, 6)
      else args.flatMap(_.toIntOption).toSet

    require(
      selected.nonEmpty && selected.subsetOf(Set(1, 2, 3, 4, 5, 6)),
      "Pass example numbers between 1 and 6 (or no arguments to run all)."
    )

    ExamplePool.use: pool =>
      var first                                               = true
      def section(n: Int, title: String)(body: => Unit): Unit =
        if selected.contains(n) then
          if !first then println()
          first = false
          println(s"$n. $title")
          body

      section(1, "Two outputs and a separate result (SimplePulls)")(ReassociationTrace.run())
      section(2, "Demand-driven pull: filter before take stops early (EffectfulPulls, pure)")(
        FilterTakeTrace.run()
      )
      section(3, "One IO read, inspected with uncons (EffectfulPulls)")(UnconsReadTrace.run(pool))
      section(4, "Infinite IO source stopped by take(2) (EffectfulPulls)")(
        InfiniteReadTrace.run(pool)
      )
      section(5, "Mid-stream failure and recovery with Handle (ErrorHandling)")(
        ErrorRecoveryTrace.run(pool)
      )
      section(6, "Resource scopes: early termination and failure cleanup (Resources)"):
        println("6a. Early termination with take(1)")
        ResourceEarlyStopTrace.run(pool)
        println("\n6b. Failure during consumption")
        ResourceFailureTrace.run(pool)

