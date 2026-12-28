module dispatch {
  var ends: int       // ends of transitions in the run's record
  var held: int       // the record a waiting dispatch was made from, or -1
  var accepted: bool  // whether the last dispatch to begin was let run

  action init = all { ends' = 0, held' = -1, accepted' = false }

  // A resume reads the run and waits for a runner.
  action dispatch = all { held == -1, held' = ends, ends' = ends, accepted' = accepted }

  // Another execution of the run records the end of a transition.
  action complete = all { ends < 3, ends' = ends + 1, held' = held, accepted' = accepted }

  // The waiting dispatch gets its runner. It may run only what is still the record.
  action begin = all { held != -1, accepted' = (held == ends), held' = -1, ends' = ends }

  action step = any { dispatch, complete, begin }

  val safe = held <= ends
}
