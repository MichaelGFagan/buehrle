# TODO

- [ ] **Standardize time-only timestamps (`HH:MM:SS`) across all loaders.** Many
  loaders already call `logging.basicConfig` with
  `format='%(asctime)s %(message)s', datefmt='%H:%M:%S'`, each in its own module.
  Others (Statcast, FanGraphs, Lahman, Chadwick) don't configure logging at all,
  so their output has no timestamps. Set this format up once, in one shared
  place, and remove the per-module copies.

- [ ] **Trim the nightly job to loaders that can change day to day.** The
  `buehrle-loads` systemd service runs every loader each night, including ones
  that only change once a year (e.g. Lahman). Decide which loaders belong in the
  daily run and which run on a slower schedule or by hand.

- [ ] **Skip or slow the nightly job in the offseason.** Most sources don't change
  between the end of the World Series and spring training. Options include
  pausing the timer, a seasonal `OnCalendar=` schedule, or having the job check
  the date itself.
