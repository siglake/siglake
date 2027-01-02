# Changelog

## 1.0.6, not yet released

### Changed

- **Where a lock in the catalog's database is what holds a program up, the
  program says so to all that ask**: `the catalog at ... was locked a moment
  ago`, where 1.0.5 said `could not be reached a moment ago`. It is so where the
  program has yet to connect, as at its start or once its connection was lost.
  Of several that ask at once one waits for the lock, for five seconds at the
  default. The others, and whoever asks within a second after it, are told what
  it found, in the log and in a reader's answer 503. It is the same lock. A line
  with `has it locked` can come before, or some seconds after (six in a run with
  a server of several tables), or not at all: so in a run where the lock had
  gone by then, and in one where a reader's question was what waited, whose
  answer had the words. What tells it in each case is the count:
  `siglake_catalog_locks_waited_out`, and of a reader
  `siglake_query_catalog_locks_waited_out`, has gone up by one for the one that
  waited, and not for those who are told so. Where the database cannot be
  reached, `could not be reached a moment ago` is said as before. By the code it
  is also still said of a lock where `SIGLAKE_CATALOG_LOCK_SECS` is 0.
- **A program whose role may not read one of the catalog's tables, and may not
  make tables either, is told which table that is**: in a run `permission denied
  for table iceberg_tables`, where 1.0.5 said `permission denied for schema
  public`. That was of the right to make tables, which the role does not need
  for these three, as they are there. What mends this refusal is `GRANT SELECT
  ON iceberg_tables, iceberg_namespace_properties, siglake_keepers TO <role>`.
  It is for the one question that every program asks as it connects. Until it is
  given, as in 1.0.5 by the code, and each of these was a run of this release, a
  server of one table and a compactor of one table end at once, with status 1. A
  server of several tables ends too where its log has rows left. Without any it
  is up and not ready, and so is a reader. And **a compactor of all namespaces
  stays up and works on no table**: its log says that the catalog could not be
  asked. Give a program that writes `INSERT`, `UPDATE` and `DELETE` on the three
  too: with those, and no right to make tables, a server committed its rows in a
  run. The role that made the tables has all of it. (A compactor of namespaces
  has a table of its own beside the three, `siglake_compactors`, by which
  several share the work. The first one makes it, and needs the right for that.
  In a run one without that right worked on every table, as if it were the only
  one, and its log said that the catalog could not be asked for its compactors.)
  A role that may make tables goes on without the right to one of the three, as
  before, but for one with a schema of its own ("Fixed", below): in a run a
  reader without that to `siglake_keepers`, which it asks for only as it
  connects, was ready and answered.

- **A count of few files that dictionaries alone tell is answered by the reader
  it is asked of** (`siglake query`, `--parts-from-files`). A reader that asks
  its peers for parts of its questions went by the bytes of the files a question
  may read. That says nothing of a count that reads none of them: how many rows
  hold a word, or one value of a column, or lie in whole minutes. Such a count
  is now asked of the peers only where it has as many indexes to ask as
  `--parts-from-files` says, which is as many as `--lookups` (256) unless told.
  One of fewer is the asked reader's own. `--parts-from-files 0` decides as
  1.0.5 did. A reader told `--parts-from-mib 0` keeps such counts too, unless it
  is told `--parts-from-files 0` as well. An answer's `stats` say why a reader
  that has peers answered alone (`one_reader`), and how many indexes such a
  count had to ask (`indexes_to_ask`). No other question goes by
  `--parts-from-files`, and a reader without peers answers as before.

  What it does was measured before the release, with 1.0.5's candidate and this
  change, on two tables at rest, one of a billion log records in 39 files and
  one of ten billion in 585: eight readers beside one, each on a machine of its
  own. The figures are medians, with the default settings where no other is
  named. Other work used the same store meanwhile, and what that cost the
  figures was not measured. A count is called sooner or later only where the
  difference is larger than what single starts of the readers lay apart.

  - **Better: the counts that now stay with one reader, asked again.** Of the
    ten billion the rows of an hour took 1.45 ms, and those of another hour
    1.46, where in parts they took 3.78 and 3.76. Of the billion the rows that
    hold a word, for three words, took 1.24 to 1.27 ms, where in parts they took
    3.45 to 3.50. That is asked again of the same reader: another has to read
    the indexes of those files for itself first.
  - **Worse: such a count of many files, asked for the first time.** Of 250
    files of the ten billion, asked as a table of their own, the rows that hold
    a word took 219 ms for this, where in parts they took 132. Of the 39 files
    of the billion it was neither sooner nor later (85 to 91 ms, and in parts 80
    to 106).
  - **Still worse than one reader without peers, and not changed by this.** A
    count of as many files as the number or more is asked in parts as before,
    and where the readers hold the numbers that is later: of the 585 files the
    three words, asked again, took 4.12 to 4.17 ms where one reader took 3.00 to
    3.09, and a word that no row holds 3.97 where one took 2.17. The tables were
    at rest and were asked through one and the same reader each time. Of one
    that is being written, or asked through another reader, it is likely to be
    more, since a commit can move files from one reader's part to another's, and
    another reader that is asked deals them otherwise; how much more was not
    measured. (The first time the three words took 163 to 168 ms in parts, for
    211 to 225: less after 8 to 10 of ten starts, but by no more than the starts
    lay apart.) With `--keep-no-data` another word that no row holds, asked
    again after three starts, took 44 ms for 34: more after each of them, but by
    no more than they lay apart. And of these counts those that a reader with
    peers answers alone are later, asked again, by 0.2 to 0.3 ms: a count of all
    rows took 0.98 ms for 0.76 of the ten billion, and 0.93 for 0.72 of the
    billion.
  - **The default number, 256, comes from how many indexes a reader asks at
    once, and is not the best for every use.** 32 to 450 files of the ten
    billion were asked as tables of their own, for two words. The first time
    parts were sooner at 192, 250 and 320 files, by 81 to 146 ms, but for one of
    these six differences, which is no larger than what single starts lay apart.
    At up to 128 files and at 450 no difference was larger than that (at 128
    files 149 and 150 ms, and 95 and 98 in parts). Asked again, parts were later
    at every number, by 1.2 to 2.2 ms. So no number is right for both. "Which
    questions" in [docs/running.md](docs/running.md#which-questions) has the
    figures, and how to find the number for your own counts.

- **A small count by one column or by the minute stays with the reader it is
  asked of, and leaves the others free** (`siglake query`, `--parts-from-mib`).
  A reader that asks its peers for parts of its questions took such a count, as
  of how many rows each service has in an hour, to be as large as the whole
  table: of a table of a gibibyte or more it asked every other reader for a part
  of it, though the hour lay in one small file. It is now forecast by the part
  of each file that lies in its time, half the bytes of a file whose time it
  takes half of, and one that comes to less than `--parts-from-mib` (1024 unless
  told) is the asked reader's own. This is so of a count by `service_name`,
  `scope_name`, `severity_text`, `span_name` or `metric_name`, of how many
  values such a column has or which, and of a count by minutes, hours or days,
  where it has no condition but a time. By `severity_number`, of the rows that
  hold a word, by two columns: every other question is weighed as before. An
  answer says `"one_reader": "reads_little"` in its `stats` where its reader
  kept it, as of any other question kept for coming to less than the number.
  Nothing at `/metrics` counts those yet.

  **Over many files these counts take longer for it, and the more so the more
  readers there are**: where no merge has touched them yet, on one machine, up
  to twice as long as in parts with four readers and up to nearly four times
  with eight. With two readers that is so of the first asking alone, up to one
  and a half times. Files are dealt evenly and a peer gives a part half its
  threads, so over such files two readers asked again are hardly sooner than
  one, four are up to twice and eight up to nearly four times as fast. If you
  would rather have that speed than the other readers' time, set
  `--parts-from-mib` lower than what such a count comes to, which may be far
  less than the default: ten hours over 459 such files came to 299 MiB, and an
  hour over 369 to 31. Every other question that comes to the number then goes
  in parts as well, and at 0 every one that can, but those that
  `--parts-from-files` keeps: no number brings back 1.0.5's way for these counts
  alone.

  - **Worse: many files that no merge has touched.** Of 30 million made-up log
    records in 471 files, ten hours counted by the minute, asked again: 238 ms
    with one reader of two threads, 65 in parts of eight of them; with four
    readers of four threads 123 for 65; with two of eight threads 65 for 63, and
    the first time 139 for 93.
  - **Worse: many values in many large files.** By scope, of which there are
    2,000, over 16 files of 61 MB: 24.6 ms with one reader of two threads, 13.7
    in parts of eight of them.
  - **A few large files, as merges leave them: later the first time.** Of the
    same records merged to 6 files, an hour to forty hours: with two readers of
    eight threads all 25 counts were later the first time, by 1.2 to 1.7 times
    (an hour by the minute: 82 ms for 48), and all sooner asked again (42 for
    59). With eight of two threads they were up to a third later both times, and
    with four of four threads the first time, and hardly asked again. It goes by
    the table: on another machine, of 30 million such records merged to 7 files,
    ten hours by the minute took one reader of two threads 80 ms and eight of
    them in parts 107.
  - **Better: small files one after another.** By service and by the minute over
    1 to 64 files of 5 MB, asked again: 1.3 to 3.6 ms with one reader of two
    threads, 3.1 to 4.9 in parts of eight of them.
  - **Better: a question over such a count that does not use its column**, as of
    how many services have more than a hundred rows. Every peer was asked for a
    part of it before it was found to be one that the asked reader answers
    alone, and still is where it comes to `--parts-from-mib` or more. One that
    comes to less is kept from the start: with two, four and eight readers it
    made fewer requests the first time in 83 of 120 cases and more in none,
    38,661 in all for 58,423, and was never the later one by more than a tenth:
    ten hours in 459 files, asked again of two readers of eight threads, took 94
    ms for 145.
  - **Eight askers at once, all at one of two readers of eight threads**, each
    asking one count after another for half a minute. Over large files it was
    worse: 1,355 counts answered for 1,657 in parts, one in a hundred took 441
    ms or more for 322, and the slowest 584 for 423, since the other reader had
    nothing to do. Over small files it was better: some 91,000 counts for
    60,000. With four askers at each of the two, as many were answered over
    large files (2,523 for 2,532), the slowest in 309 ms for 267, and over small
    ones some 100,000 for 59,000. More readers than two were not tried so. A
    program that keeps one connection has all its counts from one reader.

  Measured before the release with this change and without it, on one machine of
  16 processors, readers of 16 threads in all by `--threads`, tables on its own
  disk and at rest, one question at a time but for the askers. So the figures do
  not say what a network adds to a part, what readers on machines of their own
  give to a large one, nor how long a first asking waits for a store's requests,
  which one reader then makes alone. The guide has more of them, and [what else
  follows](docs/running.md#counts-by-one-column).

### Fixed

- **`siglake prep-ndjson` keeps numeric seconds to the nanosecond**, as it
  does RFC 3339 times. In 1.0.5 `1704067200.125` came out 64 ns early.
  A time before the first nanosecond of 1970 or past the last nanosecond
  the reader can store now fails the conversion. In particular, omit the
  field for an unknown time: an explicit zero used to become a missing time
  and take the server's time on ingest (#39, #41).
- **The start of a server of one table waits while a table of the catalog's is
  locked**, and so does `siglake compact` of one table whose `--look-secs` is
  less than a second. In 1.0.5 both waited five seconds for the lock and ended
  with status 1 as they asked again, in runs half a second later (1.0.5, "Not in
  it yet": "A server of one table ends its start where a table of the catalog's
  is locked for longer than five seconds"). They asked within the second in
  which a program does not connect anew, and were told that the catalog could
  not be reached, which ends a start. Now they are told of the lock, and ask
  until it has gone. In a run with a lock of 20 seconds, each started one second
  into it, both waited for 19.0 seconds and went on as the lock went. By the
  code, and not tried: where the lock goes in the second after a try that it
  ended, the server notices it up to a second later, and the compactor up to
  two. With `SIGLAKE_CATALOG_LOCK_SECS` at 0 both still end after ten seconds,
  as runs showed. (Pull request #29, with the first entry under "Changed".)
- **A role with a schema of its own that may not read one of the catalog's three
  tables gets no second, empty catalog there any more** (1.0.5, "Not in it yet":
  "A role with a schema of its own that may not read one of the catalog's three
  tables gets a second, empty catalog, without a word"). Where all three are
  there, a program makes none and goes on with those, and is refused only where
  it asks for the one that it may not read. In runs with such a role, none was
  made in its schema. Without the right to `siglake_keepers` its `siglake
  catalog list` printed the tables and a reader answered. Without that to
  `iceberg_tables` the list ended with status 1 and `permission denied for table
  iceberg_tables`, and printed the tables once the right was given. **A second
  catalog that an older release made is not taken away**, and the programs of
  that role still ask it: in a run with three such tables made by hand the list
  printed nothing, also once the rights were given. By the code a program of an
  older release that runs as such a role still makes one: give the rights first,
  or move all of that role's programs. What to do about it is in that entry of
  1.0.5. Where one of the three is not there at all, a second catalog can still
  be made in this way: that is not mended. Nor is it for `siglake_compactors`:
  in runs a compactor of all namespaces made one in its role's schema where
  there was none, and where the role had no right to the one in `public`. It
  does not see the compactors that are in another, nor they it. Of the
  compactors one alone keeps a table at a time, and only that one begins merges
  of it, but the work is not shared: in a run one took the three tables that
  another had handed to a third, and no way out of it was run.
- **A start with `--go-on-from-older-version` that cannot be, by its `--index`,
  its tokens, its limits or its counters' file, changes nothing** (1.0.5, "Not
  in it yet": "A start with `--go-on-from-older-version` that fails can have
  made the choice all the same"). In 1.0.5 such a start first left the later
  versions out: it forgot the requests and deleted the lists by which a start
  sees a later version. Only then did it hold `--index` against the table, read
  the files of `--tokens` and `--limits` and make that of `--stats-log`. Where
  one of them was wrong it ended, and the next start went on from the earlier
  version without a word. Now it looks at all four first. In runs on a table
  that was set back by two versions, one start for each of the four, no file of
  the table or of the server's log had changed after it but the one that has the
  number of the process. A start without the setting was still refused after
  them, and one with the setting and nothing wrong went on from the earlier
  version. The check of `--index` was contributed in pull request #31.

  With it: a start with `--make-over-old-files` whose file of tokens could not
  be read had made the table anew by then, and now has not, in a run of each
  release. With either of the two settings the directory of the file of
  `--stats-log` has to be there before the start, also where the making of the
  table would make it. Any other start looks at the three files once its tables
  are open, as before. What an earlier run wrote to the file of `--stats-log` is
  taken away once the tables are open, as before: so a start that ends before
  that leaves it, and one that finds its port taken does not, as a run showed.
  Where there is no such file yet, a start with either setting that is refused
  can leave an empty one. And a start with `--go-on-from-older-version` that
  finds no later version says now that none `is known from its list of files`,
  and in which cases it does not see one. 1.0.5 said that none `was made`, which
  it cannot know.

  **Not mended: a start that ends later has still made the choice.** So it is
  where another program has its port, where its log is damaged and it has
  `--wal-stop-at-damage`, and where another table of the same server cannot be
  opened, as runs of this release showed. What to do then is in that entry of
  1.0.5, and under "When the catalog's database is put back" in
  [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back). Nor
  are the two others of issue #30: a table that comes back to its catalog while
  such a start, or one with `--make-over-old-files`, is at work, and a list of
  files from another line of versions that has the same number as the one that
  the catalog names. 1.0.5 names both under "Not in it yet".

- **A question that keeps a few rows in an order other than by time is answered
  in parts, and leaves no sound peer out.** 1.0.5 names the fault under "Not in
  it yet": "A question that keeps a few rows in an order other than by time can
  end at one reader, and leave a sound peer out for some five seconds". Over a
  time that begins and ends inside files and reaches into few of them, the
  parts of two readers named the same columns in two orders, or one of them by
  the names that the question gives them (`select body as message`), and were
  not put together. Every reader now plans such a part in one shape, with its
  columns in the order of their names, and such a question stays in parts
  without `timestamp` among what it selects.

  Should a part not fit with the others all the same, its peer is not left out
  for it, where the two readers are of one build and planned it on the same
  terms: the asked reader runs that part itself, or answers the question alone,
  and goes on asking the peer for its parts of other questions. In
  `siglake_query_parts_not_given` such a part is counted `question` and not
  `refused`, and the log says so of a peer once a minute at the most. Where rows
  are equal in all that a question sorts by, it may keep others of them in parts
  than a reader alone does, as two readers alone may.

  Ninety such questions were asked of two readers, of three and of four, one at
  a time, of two tables at rest on one machine, and the same ninety with `as
  message` and `as service` for the columns they select. Of either ninety, 25,
  65 and all 90 ended at one reader and left a peer out without the change.
  With it every one was answered in parts, no peer was left out, and every
  answer was that of a reader without peers, row for row. They were of five
  forms, over eighteen times. Another 481, of 37 forms and of two small tables,
  were answered so too. A table that is being written was not tried.

  Over ten million rows in two files at rest, by two and four readers of four
  threads on one machine, those that were answered in parts before take as long
  as they did. Those that ended at one of four readers and are now answered in
  parts took a twentieth to a fifth less at their first asking and a third more
  when asked again: asked again, so small a question takes longer in parts than
  of one reader, and unless `--parts-from-mib` is set lower it is not asked in
  parts.

- **A gzip body that does not decompress is answered 400, not 413.** The last
  four bytes of a gzip body say how long it is decompressed, and a body was
  refused as too large where they said more than a request may be, before
  anything else of it was looked at. Plain JSON sent with
  `Content-Encoding: gzip` ends in bytes that read as about 2 GiB, and a body
  cut short ends in whatever it was cut at: both were told `request body too
  large`, and now are told `request body does not decompress` (400,
  `INVALID_ARGUMENT`). A body that does decompress to more than may be taken
  is answered 413 as before, after it has been decompressed that far.
  (Pull request #24.)
- **A compactor that finds, as it tidies a table, that the catalog names an
  earlier version of it begins no look over the store.** 1.0.5 said so and began
  the look all the same. Most often the look found it too, by the table's list
  of files, deleted nothing, and counted one more in `siglake_upkeep_failures`.
  Where there was no such list it went by the earlier version, by the code. It
  could be so only where the catalog was put back within one turn of the
  compactor. Not mended, by the code and not tried: a server that does its own
  upkeep asks before its turn, but begins its look all the same where the
  catalog is put back during the turn; and a compactor that tidies a table at
  rest asks nobody before the look.
- **A table that is gone on with is no longer counted as one whose catalog
  names an earlier version.** Where a server had waited because the table's
  list of files named a later version, and went on once the list named none,
  `siglake_tables_set_back` stayed at 1 and the table was not closed for want
  of requests: by the code until the server's next look of upkeep, ten minutes
  at the default, and with `--compactor` until a commit of it met another
  writer's or a merge of its own failed. One line of the log is no longer said
  in that case: where 1.0.5 then said `the catalog at … names version … of the
  table … now, and it is gone on with`, a server now just stops saying `for N
  s now: …` each minute. Where the catalog names the later version again, the
  line is said as before.
  (Both were contributed in pull request #32. Their tests ran on x86-64 and
  arm64, and with each of the three changed lines taken out in turn a test
  failed.)

## 1.0.5, 1 January 2027

### Moving from 1.0.4

- **Move every program of a table.** What this release mends of a table whose
  catalog was put back or has it no longer, and of a commit whose answer was
  lost, holds once every server, compactor and `siglake upkeep` that works on
  the table is of this release. One of an older release beside them still makes
  a table anew over the old one's files, still goes on from an earlier version,
  and still deletes. Move what runs the table's upkeep first, the compactor or
  the server that keeps the table. "Moving to 1.0.5" in
  [docs/running.md](docs/running.md#moving-to-105) has the steps.
- **See that no two servers have the same log name before you move.** The name
  is in the file `log-name` of each log's directory, and two servers have the
  same one where the directory of the one was copied for the other. Up to 1.0.4
  both ran on, and could put rows in the table twice after a kill. From this
  release each of the two ends itself once the other has committed.
- **A server ends itself in one case more, and wherever it does it is with
  status 1 now.** The new case is a table that bears another record of the
  server's log than its own ("The rows of a commit that outlives its server",
  below). It takes all of the server's tables with it, and the server is to be
  started again. The other cases, a commit that fails for good, a log that
  cannot be written and a batch that cannot be written, ended it by a signal
  before (134 in a shell, and a core where one is kept). A crash of the program
  is still a signal. A supervisor that starts a server again only after a
  signal no longer does: of systemd that is `Restart=on-abnormal` and
  `Restart=on-abort`; `on-failure` and `always` do.
- **Nothing waits in the catalog's database for a lock for longer than five
  seconds**, where 1.0.4 waited for as long as the lock was held. A
  `lock_timeout` that was given to the programs' role on the advice of 1.0.4 is
  no longer needed, and does no harm. What looks for the programs' statements
  in `pg_stat_activity` finds them by another beginning: `SELECT
  set_config('lock_timeout'`, with `UPDATE iceberg_tables SET
  metadata_location` further on. And a server that has a table of its own (a
  `--sink` that is not `null`) ends its start where the catalog is locked for
  longer than that: one with others beside it (`--tables-root`) as it is meant
  to, and one that has no other tables by a fault (see "Not in it yet"). In
  1.0.4 each outlasted a lock of between five and ten seconds. A server or a
  compactor has one connection to that database in ordinary work, as before,
  and up to four while something holds a lock (more where
  `SIGLAKE_CATALOG_LOCK_SECS` is 0): see that a limit of the role or of a
  pooler leaves room for them. See "Changed".
- **Some starts are refused that went on before**: on a table that its catalog
  no longer has while its files are there, and on one of which a later version
  was made than the catalog names. On the second `siglake upkeep` is refused as
  well, with status 1. The line says what to run. A server of several tables
  that has rows of such a table in its log does not start for any of its tables
  until that is seen to. A script that empties a table with `siglake catalog
  forget` and a start has to end every server and compactor of the table before
  the `forget`: one that runs on takes nothing of the new table, and where its
  line has a command, that one would put the old table back. A server's own
  table (`--sink`) is then made by one start with `--make-over-old-files`, and
  the start after it is without. One that requests name is made by `siglake
  create-table <namespace.table> --tables-root ... --make-over-old-files`, with
  what the old one had (`--shape traces` or `--shape metrics` where it is not
  one of logs, `--partition day` where it is divided by days, and its `--index`
  and `--retention-secs`, if any), before the servers are started. Or give the
  new table another place. Where a table was put back on purpose, by hand in the
  database, and nothing has been committed to it since, its next start may be
  refused as well: `--go-on-from-older-version`, for one start and beside the
  settings that the server always has, is the way on (what one that fails leaves
  behind is under "Not in it yet"). One cause of the first refusal is made worse
  by the commands of its line: a second, empty catalog in a schema of the role's
  own ("Not in it yet").
- **Where a table was made anew under an older release, upkeep now fails and
  says so.** It says that `the files of another table lie at ...`, with that
  one's newest version and rows and the command for each of the two ways, and no
  longer deletes those files by itself. That can come up to a day after the
  move, once something there is due to be deleted. If `--upkeep-orphan-secs 0`
  was set as 1.0.4 advised, it comes when the setting is taken out. Take it out
  only once every table has been seen to hold its rows: of a table that was put
  back and written on from there, upkeep deletes the files that only the lost
  versions name, and those rows cannot be had back then. No line says so, only
  the count `siglake_upkeep_orphans` rises. What is left of the old table's
  files stays until one of the two commands has been run. **Before either, see
  that the other table is not in use through a second catalog** ("Not in it
  yet", a role with a schema of its own): `SELECT schemaname FROM pg_tables
  WHERE tablename = 'iceberg_tables'` names every schema that has one. Where it
  is, run neither: by the code the first deletes the files of a table that
  others write and read, and the second has both catalogs name that table, each
  without what the other commits.
- **The way back from a catalog that was put back is another one.** 1.0.4's
  steps began with killing every program and ended with an `UPDATE` or an
  `INSERT` by hand. Now a program that sees it says so and waits, and `siglake
  catalog point` does what the SQL did and deletes the lists that had to be
  deleted by hand. The old steps are still in the guide, for what the programs
  cannot see.
- **The upkeep of a server or a compactor fails over a table that the catalog
  no longer has**, at each look (`upkeep failed, to be tried again: ...`,
  `siglake_upkeep_failures`). In 1.0.4 such a look found no version, and was
  counted as one that had gone well. `siglake upkeep` ends with status 1 there,
  as it did, and says now what lies at the table's place. Where it has opened
  the table and its look fails it still ends with 0, and the failure is in
  `error` of what it prints.
- **A server with `--no-wal` lets go of the rows of a commit of which it cannot
  tell whether it was made**, where 1.0.4 put them in again and could have them
  in the table twice. They are in the table or they are lost, and the server
  says so (`rows may be lost: ...`), counts them (`siglake_rows_in_doubt`) and
  goes on. As a rule it takes a server that alone is cut off from the catalog
  for more than half an hour, at the defaults, just as it commits. A server
  that keeps its log, as every server does unless told, is not touched by this.
- **Lines and figures that an alert may go by.** `commit of metadata version
  ... has failed for ... s, and is still tried` comes once a minute by the
  clock, with the seconds that have gone by; it came after a hundred and twenty
  tries, each counted as half a second. A server whose table left its catalog
  said at its end `metadata version ... exists but cannot be read` and now says
  `the catalog at ... no longer has the table ...`. A merge that is ended
  because another writer has taken a commit of it is counted in
  `siglake_merges_overtaken` and no longer in `siglake_merge_failures`.

### New

- **`siglake catalog point <namespace.table> <metadata file>`** has the catalog
  name a version of a table again: of a table that it no longer has, or of one
  that it has at another version. It first sees that the version is whole, and
  refuses one that lacks any file it names; it refuses a place that the catalog
  has under another name; and it changes nothing where the catalog has come to
  say something else meanwhile. Then it deletes the lists of files that are of
  no version of the table any more, since readers and starts go by those. What
  was committed to the version that the catalog named before is out of the
  table then: no command puts two lines of versions together. It does not see
  whether programs are running. Start every reader of the table again after it.
- **`--make-over-old-files`** is for whoever means a new table in an old one's
  place: for `siglake create-table`, or for one start of the server whose own
  table it is (`--sink`). End every server and compactor that has had the old
  table first, and start the others after the new one is made: one that runs on
  takes nothing of the new table, and says so until it is ended and started
  again. Upkeep deletes the old one's files then: at its next look the data
  files that are more than a day older than the new table, at the defaults, and
  the others as they come to that age. It is never for more than one table:
  `create-workspace` does not take it, and neither does a server that has only
  tables that requests name. Take it out of a unit file after that start: left
  there, the table is made anew the next time that its catalog does not have
  it.
- **`--go-on-from-older-version`** is for one start of a server where the
  earlier version is the one to keep. Stop every program that writes the table
  first. What was committed after that version is out of the table then, and a
  request of that time that is sent again to this server is taken again. The
  start first sees that the earlier version is whole, and is refused where it
  is not. It is for every table that the server opens, for as long as it runs:
  once they are open start it again without. A start that fails can have made
  the choice all the same: see "Not in it yet".
- **`siglake upkeep --of-another-table`** lets go of the files of a table over
  which a release before this one made another. It goes with `--orphan-secs`,
  and only this command has it.
- **`--wal-stop-at-another-record=false`** has a server go on where it would
  stop at another record of its log. **Rows can then be in the table twice**,
  as in every release before. It is for the time until one of two servers has a
  log of its own, or until `SIGLAKE_CATALOG` names the database that takes the
  writes. The log says it at once and once a minute (`rows may be in the table
  twice: ...`), and `siglake_commits_past_another_record` counts each such
  commit.
- **`SIGLAKE_CATALOG_LOCK_SECS`**, in the environment of a program, is how long
  a statement of it may wait for a lock in the catalog's database: 5 unless
  told, 3600 at the most, and 0 for no bound, as before: a commit then waits
  for as long as the lock is held, that of a server that was killed as well,
  the commits of the server's other tables wait behind it, and each server
  leaves one more connection waiting in the database every ten seconds or so.
- **Figures**, each of which stays at nothing in ordinary work, but for the
  last:
  - `siglake_tables_set_back`, how many tables of the program its catalog names
    at an earlier version now, and `siglake_catalog_set_backs`, how often it
    came to that. The first is one to put an alert on.
  - `siglake_catalog_locks_waited_out`, and of a reader
    `siglake_query_catalog_locks_waited_out`: statements that waited for a lock
    for as long as they may.
  - `siglake_commits_in_doubt`, commits of any kind of which it could not be
    told whether they were made, and `siglake_rows_in_doubt`, the rows of those
    that a server without a log let go of.
  - `siglake_upkeep_versions_without_a_list`, old versions without a manifest
    list that upkeep went on past, and `versions_without_a_list` in what
    `siglake upkeep` prints.
  - `siglake_merges_overtaken`, merges that were ended because another writer
    had taken a commit of them.

### Changed

- **No statement that a server, a compactor or a reader sends to the catalog's
  database waits for a lock for longer than five seconds.** While another
  session held a table's row, a server of 1.0.4 left a statement and a
  connection behind there every ten seconds or so, and each was still there
  when the lock went. Now the database ends the statement, and one that waits
  for several locks, one after another, after nine seconds. A commit that meets
  this was not made, and is tried again after half a second, with its rows in
  the log meanwhile. A start of a server of one table was meant to wait while
  the catalog is locked, and ends where that lasts longer than five seconds
  (see "Not in it yet"); a compactor's waits. A server of several tables
  starts, and is not ready until the tables with rows left in its log are open;
  a request for a table that is not open is answered 503 meanwhile. A reader
  goes on answering from the version it last saw. It costs something where a
  lock is held for longer by right, as by `VACUUM FULL` or a long migration:
  commits wait in the log then, as while the catalog is away. The bound was
  tried on Postgres 17. By what is known of Postgres, and not tried: up to its
  version 10 the nine seconds do not hold.
- **A commit that waits for its table's row holds up no other table of the
  server.** All that a program asked of the catalog went over one connection,
  one thing behind the other. Now a commit that meets a lock waits on a
  connection of its own. A program has four connections at the most where the
  database answers: the one it asks over, and up to three for what waits for a
  lock, each closed after it. With `SIGLAKE_CATALOG_LOCK_SECS` at 0 all of this
  is as it was.
- **A commit of rows takes two questions and answers of the catalog's
  database** where it took six.
- **The merges of a table that are put in together no longer fail together.**
  Where another writer has taken a commit of one of them, only that one is
  refused and the others go in; before, all were refused and made again. A
  merge under way that has lost a commit so is ended when its table is next
  looked at (by a compactor at its next look, by a server at its next commit of
  rows or when another merge ends) in place of being made to its end and then
  refused.
- **A look of upkeep deletes nothing once the catalog names another table, or
  an earlier version, than it did when the look began.** It asks right before
  each delete: once or twice for each version that it retires, and once for
  every thousand files that no version names, beside a few for the look as a
  whole.
- **A commit that is not one of rows first looks whether a later version of the
  table was made than the catalog names**, before each try: it reads the
  table's list of files for that (`metadata/current.files.json.zst`), which can
  be megabytes for a table of very many files. A commit of rows does not, and
  costs no more than before.
- **`siglake catalog register` refuses more**: a table that has gone on in a
  catalog since it was registered, which it put back to the version it was
  registered at, and a place that the catalog has under another name.
- **The names of a log's files are longer by six digits**
  (`<wal-dir>/shard-<n>/<start>-<number>.wal`): see "Two servers on copies of
  one log" under "Fixed". This release and those before it read each other's.

### Fixed

- **A table that its catalog no longer has is not made anew over its old files,
  and those are not deleted.** A server, `siglake create-table` or `siglake
  create-workspace` that found no row for a table in the catalog made an empty
  one at the same place, and upkeep then deleted the old one's files (1.0.4,
  "Not in it yet": "A table that its catalog no longer names is made anew over
  its old files, and those are then deleted"). Now no table is made where the
  files of another lie, and nothing of them is deleted. The program says which
  version is there, with how many rows, and the command that has it back. A
  server's own table ends its start. A server of several tables that has none
  of the table's rows in its log starts, and answers requests for that one 503.
  One that has some does not start, for none of its tables, until the table is
  back; the rows stay in its log. One that is at work when the row goes ends at
  that table's next commit, with all its tables, as before, and with `--no-wal`
  the rows that were not committed are lost. The same holds for a place that
  the catalog has under another name, and there the line says the name. Data
  files at a place that has no metadata file at all are not seen.

  It was seen with the programs themselves, with the catalog in a Postgres and
  the tables on a disk of the same machine. The row was taken out by `siglake
  catalog forget` or by a `DELETE`, or the table was asked for by another name;
  a server was started, or ran on. Every file of the table was still there, and
  after the command every row was there once.
- **A table is not written on from an earlier version than it has had, by a
  program that knows of the later one.** Where the catalog's database was put
  back to an earlier time, or a copy of it that lags answered, a server or a
  compactor went on from the version that was named, and the rows committed
  since were out of the table without a word (1.0.4, "Not in it yet": "A
  catalog's database that is put back to an earlier state takes rows out of its
  tables"). Now one that has the later version commits nothing and deletes
  nothing. It says both versions, at once and once a minute, with the command
  that puts the table forward, keeps what it takes in its log, and goes on by
  itself once the catalog names its version again. Where the catalog names
  another table under the name, made later than the one that the program had,
  as after `--make-over-old-files`, the line says that and when it was made,
  names the metadata file that the program had, and has no command, since the
  one that puts a table forward would put the old table back in the new one's
  place. The program waits there too, and takes the new table once it is ended
  and started again; a server without a log loses the rows that it has then.
  Where the new table was not meant, as one that a server of an earlier release
  made by itself, the guide says how to have the old one back. Told to stop
  while it is so, a server with a log ends with status 1 and says how many rows
  are in the log and not in the table; one without a log waits, with its rows
  in memory. A compactor, `siglake upkeep` and the start of a server find the
  later version by the table's list of files where that names one of a higher
  number than the catalog does, and a start is then refused. **A second server
  that has not read the later version is not among them**: see "Not in it yet".
  What to do in each case is under "When the catalog's database is put back" in
  [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back).

  It was seen with the programs themselves: the table's row was set back by
  hand in the database, under a server at work, before a start and beside a
  compactor. That stands for a restore or a failover: no database was restored
  in it or failed over. The line of another table was seen under a server with
  a log and under one without, and a table that 1.0.4 had made anew by itself
  was put aside again for the old one, with every row that this had. Of two
  servers of which one had gone on from the earlier version, both at work when
  the command was run, 21 of 22 acknowledged rows were in the table at the end:
  the one that was missing had been committed to the earlier version before. Of
  two servers that had each committed a later version, all 18 acknowledged rows
  were there with the command for the last of the two versions, and 15 with
  that for the one before it.
- **A program whose commit was made, and whose answer was lost, knows it for
  its own.** Two faults of 1.0.4 are mended by it ("Not in it yet": "A commit
  that its writer does not know again", and "Where `SIGLAKE_CATALOG` sends what
  is only read to a copy that lags, a commit can delete its own list of
  manifests"). A program that was cut off from the catalog just as it
  committed, while others made a hundred versions of the table or for longer
  than versions are kept, took its own commit for another's. It then deleted
  the manifest list of a merge, a drop or a gathering that was made, and upkeep
  of the table failed from there on; and a server with `--no-wal` put the rows
  in a second time. And where a copy of the catalog's database that lags was
  asked, a commit of any program could delete its own list, and no server could
  open the table until that was mended by hand.

  A program now takes a commit for not made only where the table shows that.
  For it, it goes through the versions made since, and sends the commit again,
  as it was, where the catalog still names the version it was made from. Where
  the table no longer shows it, which takes more than half an hour at the
  defaults, or a store that refuses for a minute to give out an older version
  while it gives out the newest, nothing is deleted and nothing is put in
  again. What is left to merge is planned from what the table holds. The rows
  of a server that keeps its log are known by the log's entry in the table, as
  before; those of a server with `--no-wal` are let go of ("Moving from
  1.0.4").
- **Upkeep goes on past an old version whose manifest list is gone, where that
  version was a merge, a drop or a gathering.** A table in a catalog that the
  first of those two faults left with such a version is mended by it, once what
  keeps it is of this release. Rows that the fault put in twice stay twice, and
  a table that it left unreadable stays so. Upkeep failed at that version at
  every look, and every version from there on stayed in the store. Now it says
  so once (`upkeep: version ... has no manifest list in the store: ...`) and
  counts it: the metadata of that version and of the one before it are taken
  away, and nothing that either named is deleted with them. What no later
  version names goes with the files that no version names, at the default a day
  later. Where those are not looked for (`--upkeep-orphan-secs 0`, or `siglake
  upkeep` without `--orphan-secs`) it stays in the store. What upkeep does not
  go past is under "Not in it yet".
- **The rows of a commit that outlives its server are not put in twice.** A
  server that was killed while a commit of it waited in the catalog's database,
  and that was started again before the database made that commit, put those
  rows in the table a second time (1.0.4, "Not in it yet": "The rows of a
  commit that outlives its server"). Two things keep from it. Such a commit no
  longer waits longer than its bound, above. And if it is made all the same
  after the next start has read the log back, the server finds at its next
  commit that the table bears another record of its log than the last that it
  read or wrote. It puts none of the rows in, says so, waits for six seconds at
  the most for the commits of its other tables that are on their way, and
  **ends itself with status 1**. The start after that goes by the record that
  is there, and every row is in the table once. With `--no-wal` a server bears
  no record, and none of this is for it.

  The line says whose record it most likely is, by the clocks of the machines
  that wrote them: that of a server that was killed, where the server is just
  to be started again; that of another server that runs under this log's name,
  where both are to be stopped until each has a log of its own; or an older
  one, where the table was set back or a copy of the catalog's database was
  asked. What to do is under "What to watch" in
  [docs/running.md](docs/running.md#what-to-watch), at "A server that stops at
  another record of its log".

  It was seen with the program itself and the catalog in a Postgres 17. With
  the bound, a server was killed while its commit waited for a lock, and was
  started again: 15 rows sent, 15 in the table, and no server stopped. With the
  bound off (`SIGLAKE_CATALOG_LOCK_SECS=0`) the server stopped once, and after
  the next start the 15 rows were there once each.
- **A question is no longer refused for memory where a part of it had only to
  wait its turn.** A step about to make much at one time looked for room, and
  only then whether another step was at work that would give some back. Where
  that one was done between the two, the question was refused (507, kind
  `memory`) though the room was free. 1.0.3 and 1.0.4 can do so (1.0.4, "Not in
  it yet": "A question given up for memory that had only to wait its turn");
  how often is not known, and no answer was wrong. A question for which there
  is no room is refused as before.
- **With `--spare-threads`, a spare thread no longer goes to sleep in the place
  of another that is at work.** In 1.0.3 and 1.0.4 it could, where the runtime
  had given its worker to another thread meanwhile. Then one more thread was
  awake than was told, fewer slept later than were asked for, and
  `siglake_query_spare_threads_let_in` could stay above 0 with nothing at work.
  It came most often where processors were few. No question was lost or
  answered wrongly in the runs that showed it. The setting is still to be tried
  and not for production, and off unless it is given.
- **A table that a reader has let go of no longer stays in memory until the
  next question has ended.** Of the tables that it found through the catalog, a
  reader lets go of those asked about longest ago, past `--tables-kept` (4,096
  unless told) or `--tables-kept-mib`. Where something that a question had left
  to be done, as the packing of a file's footer, still had a part of such a
  table, the table could stay in memory all the same, with its list of files
  and what was held of their metadata. `siglake_query_tables_kept` and
  `siglake_query_tables_kept_bytes` no longer counted it. It could stay so
  until the next question had ended: in a reader that nobody asked, until
  somebody did. It was seen in a test. 1.0.3 and 1.0.4 can do so too, by the
  code; how often is not known, and how much memory it was has not been
  measured. By the code no answer was wrong and no table was lost: a question
  about such a table finds it in the catalog again, as before.
- **A merge that is let go of stops, and its memory is counted until it has.**
  A merge or a fold that was let go of, because its table was closed, because
  another file of the same merge failed, or because the store failed a fold,
  went on working for a file nobody took, while its memory, and a fold's part
  of the scratch disk, were counted free. Its threads are told now and stop
  after the step they are at, and what it holds is counted until they have:
  `siglake_merge_need_bytes` can stay up that much longer. A small merge made
  whole in memory still goes to its end, and so does what `siglake merge` has
  under way when one of its merges fails.
- **Two merges of old files are not begun into the memory of one.** Two tables
  of a process that planned at the same moment could each begin a merge of old
  files or a fold into it. Looking for that memory and taking it are now one
  step.
- **Two servers on copies of one log no longer name its files alike.** The
  files were named by the millisecond in which the server began the log. Where
  two such servers began in the same one, what the first committed named a file
  of the second's as well, and the second's next start deleted that file as one
  whose rows are in the table: rows that it had acknowledged were lost, and
  nothing said so. It was seen in a test. Six digits drawn by chance follow the
  millisecond now.
- **Several programs can be started at once on a database that has no catalog
  yet.** All but one are told that the catalog's tables are there already,
  which can be a moment before the database finds them. They asked once more,
  at once, and a server of one table could end its start; started again it went
  through. They ask again after a pause now.
- **A reader reads a file's footer with what it says of the plain columns
  that come after nested ones.** A footer is read without what it says of
  the values of columns no question is narrowed by, and the reader that
  chose the columns took a list of structs for one Parquet column where it
  is several, so that the plain columns after one were looked for in the
  wrong place. In a table of traces a footer was so read without the least
  and greatest values of `dropped_events_count` and `dropped_links_count`,
  and in a table of metrics without those of `resource_schema_url`,
  `scope_schema_url`, `scope_name` and `scope_version`: a question that
  compares one of them with a value was not told by them which row groups
  and pages its rows are not in, and read that column there to find out.
  The values of four columns within `events`, and of eleven within the
  lists of a table of metrics, were read and kept for nothing: no question
  is narrowed by those. No answer was wrong, and a table of logs was read
  as it should be. So in every release since 1.0.0, by the code: what it
  cost a question has not been measured.

- **A token from standard input is read to the end of its first line, and no
  longer.** `--token-stdin` read the whole of standard input, up to 64 KiB, and
  so a caller that wrote a token's line and kept standard input open waited for
  it to end. It takes the first line as the token now and waits for no more,
  and a line longer than 64 KiB is refused, as a token file that long is:
  before, the first 64 KiB of the line were taken as the token. What stands
  after the first line is not used, but up to 8 KiB of it may still be taken
  from the input with the line, and a program that reads the same input after
  the client does not get that part.

### Not in it yet

- **A second server that has not read a table's later version commits its rows
  on the earlier one.** Where the catalog's database was put back to an earlier
  time, or a copy of it that lags answers, a server that has the table's last
  version commits nothing on the earlier one and says so. A second server of
  the same table that last looked before that version was made has not had it,
  and nothing looks wrong to it: it commits its rows on the earlier version.
  **Its first such commit writes the table's list of files over, and nothing
  finds the later version afterwards**: only a program that has that version
  still says so. If there is none, the rows committed in the later version are
  out of the table without a word, and upkeep deletes their files in time.
  Where the second server is killed before it has written the list, the later
  version's list is still there, and a start does not go by it either once the
  two versions have the same number; nor, by the code, do a compactor and
  upkeep.

  Every other commit looks for a later version first. A commit of rows does
  not: it would read that list, which can be megabytes, every few seconds.
  Until that is mended: have one server for a table where the catalog's
  database may be put back. Where there are more and it was put back, first
  kill (SIGKILL) each server of a release before 1.0.5, which never says so,
  and keep it from being started again until the command below was run. Then
  find the last version that was made before the database was put back, as the
  guide says: a server names in its line the one that it made or read last
  itself, another can have made a later one, and what was committed after the
  version that the command names is out of the table and in no log. Run the
  command for that one at once, with the servers of this release at work, and
  start none before it. What the second server commits before the command is
  out of the table after it. What it has not committed then stays in its log,
  where it has one, and goes into the table once that server is stopped and
  started again after the command. Until then it says such a line itself, with
  a command of its own: do not run that. Do not kill it before the command: in
  a run one that was killed, and started again before it, committed the rows of
  its log to the earlier version, and they were in neither the table nor the
  log afterwards. Of a second server with `--no-wal` the rows that it has then
  are lost, by the code. The steps, and what is different in Kubernetes, are
  under "When the catalog's database is put back" in
  [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back).
- **A start, a compactor or upkeep that has no list to go by goes on from the
  earlier version without a word.** They see that a later version was made by
  the table's list of files alone (`metadata/current.files.json.zst`). There is
  none where the server that made the later version was killed before it wrote
  the list, where the table has more than 200,000 files that are listed one by
  one, and after some starts with `--go-on-from-older-version` or
  `--make-over-old-files` (the next two entries). It may also be damaged, or the
  store may refuse to give it out. **So start nothing in order to see whether a
  table was put back**: ask `siglake catalog where`, and look at the files, as
  the same section of the guide says.

  What else is left of the two mends of a catalog that was put back, all of it
  by the code:

  - Where a table was made anew on purpose, and the database was put back to
    before that, the catalog names the old table again, and a start, a compactor
    and upkeep go on with it, without the rows of the new one: only a program
    that has the new one says so. Upkeep says that `the files of another table
    lie at ...` and leaves them, but where the old table had itself been made
    with `--make-over-old-files` it deletes the new one's files as they come to
    be more than a day old, as upkeep of a release before 1.0.5 does in every
    case: what to do before upkeep looks is under "What is not seen" in
    [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back).
  - What a program asks before a try at a commit, and before a delete, it asks
    a moment before. Where the catalog is put back in between, that one try or
    that one delete, of a thousand files at the most, goes by what was so until
    then. A start with `--make-over-old-files` or `--go-on-from-older-version`
    asks before it forgets the requests and deletes the lists, and not again in
    between: see the entry below on a table that comes back.
  - A program of an older release beside goes on as it did.
  - `--make-over-old-files` or `--go-on-from-older-version` that is left in a
    server's settings does its work again the next time, without a refusal. And
    another server of the table, or one that is running, still knows the
    requests that it took, and does not take one again whose rows have left the
    table.
  - A compactor, or a server without a log, that waits while others make some
    hundred versions on the earlier line takes those for the table's.
  - A server without a log that is killed while it waits loses the rows it has.
  - A place whose metadata files are all gone is not known for a table's.
- **A start with `--go-on-from-older-version` that fails can have made the
  choice all the same.** It leaves out the later versions before it has looked
  at everything else it needs. Once it has said that the table `is gone on with
  from version ...`, the choice is made, also where it then ends with status 1:
  because `--index` asks for other indexes than the table has (`the table at ...
  was created with ...`), or because another program has its port. The requests
  that it had committed are forgotten then, and the list by which a start sees
  the later version is deleted. **No row is lost by that alone.** But the next
  start goes on from the earlier version without a word, and one with the
  setting says that `no later version ... was made`, which is not so. If the
  earlier version is meant, put right what the start ended with and start it
  again.

  If the later one is wanted after all, start nothing, and keep whatever starts
  the server again from doing it: a start commits on the earlier version, and
  its upkeep deletes the later one's files in time. Ask `siglake catalog where`,
  and hold the version that it names against the one in the line `is gone on
  with from version ...` of the first such start (a start after it does not say
  that line).

  - **It is that one.** Run the `siglake catalog point` that the refusal before
    had named, which writes the list again, and then start the server. (Where
    there was no refusal, or its line is gone, step 3 of the steps by hand in
    the guide finds the file.)
  - **It is a later one, and the command was not run.** Take it that the start
    committed rows of its log on the earlier version before it ended, as one
    does whose log takes longer than five seconds to read: it commits every five
    seconds while it reads, and asks for its port only after that. (By the code
    one that `--index` ended has not read its log yet.) No command puts the two
    lines of versions together, so choose:
    - **To keep the rows of the log, do not run the command.** Free the port and
      start the server again, with the setting or without. In a run with a log
      of 60,000,070 rows, which took 24 seconds to read, all of them were in the
      table then. What was committed after the earlier version is out of it,
      unless it is sent again (the start has forgotten those requests, so they
      are taken).
    - **To keep the later version, run the command.** What the start committed
      is then in neither the table nor the log: 47,493,626 rows in that run.
      They are lost unless they are sent again, and for ten to twenty minutes
      the server answers them as taken and does not take them, unless the
      directory `seen` in its log directory is deleted first (the guide says
      when).
  - **The command was run already**, and no program of the table was at work
    then or has been started since: it can be taken back. Run it once more with
    the file that it printed as `before`, and choose as above.

  A request whose rows the later version has, sent again after the command, has
  them in the table twice: what the server would have known of it for ten to
  twenty minutes is gone. (1.0.4 has no such setting, and by its code no start
  of it deletes what the server remembers of its requests before its time.)

  So give that start the settings that the server always has and this one beside
  them, and see that nothing else has its port. By the code a start with
  `--make-over-old-files` that fails after it has said that the table `is made
  anew` has made it, too.
- **A table that comes back to its catalog while a start with
  `--make-over-old-files` is at work can lose its list, and loses the memory of
  its requests.** Such a start forgets the requests and deletes the old table's
  lists, and then makes the new one. Where the catalog has the table again by
  then, by `siglake catalog point` or a restore that was still under way, the
  start says `nothing is made` and opens the table at the version that the
  catalog names. Where that is the last one, every row is there. **Where a
  restore brought an earlier one, the start goes on from that without a word**,
  by the code: it has deleted the list that it would have seen it by. In both
  cases a request whose rows are in that version has them there twice if it is
  sent again, and until the next commit, an orderly stop or, by the code,
  upkeep's next look has written the list again, a catalog that is put back is
  not noticed by a start. (`siglake catalog point` writes the list itself at its
  end: in a run with it the list was there, and only the requests were
  forgotten.) The time for it is that of the deletes: well under a second with a
  few lists on a disk, and by the code one request for each list in a bucket. By
  the code `siglake create-table` with that setting can lose the list in the
  same way; it forgets no request. With `--retention-secs` it also writes that
  on the table that came back, and prints `"made":true`: in a run the rows older
  than that had left the table after the next looks of upkeep (they are ten
  minutes apart by default, and the next can be due at once), and stayed where
  `siglake retention` had set back what the table had before, ahead of that look
  (`--as-told` where it had said nothing). (By its code 1.0.4, which made such a
  table anew without being asked, opened one that came back with its list and
  its requests.)

  With `--go-on-from-older-version` there is such a time too, and by the code it
  is longer: the start also lists every file of the table in it. Where the
  catalog comes to name the later version in that time, the start says that the
  table `is gone on with from version ...` all the same, and has forgotten the
  requests and deleted the lists. In a run such a server ended with status 1 at
  its first commit of rows (`... bears another record of the log ...`), with
  those rows in its log, and the start after it put them in and wrote the list;
  a request from before that was sent again had its rows in the table twice.

  So change nothing in the catalog while such a start is at work. Where it was
  so, ask `siglake catalog where`, and see by step 3 of the steps by hand in the
  guide whether that is the last version that was made. Where it is, stop the
  server in order and start it again without the setting: the stop writes the
  list, or, where the server ends with status 1 at it, the next start's first
  commit does. Where it is an earlier one (and not the one that
  `--go-on-from-older-version` was to go on from), the catalog was put back and
  nothing has seen it: go by those steps from the first. Nothing brings back
  what the server knew of the requests: what was answered before that start is
  not to be sent again.
- **A table that a copy of the catalog's database that lags has left without
  its newest list is not mended by this release.** The program no longer
  deletes that list, and copying the two files by hand, as 1.0.4 says under
  "Not in it yet", is still the way for one that is in that state. One case
  stays open: a commit lost its list so, and the catalog's database was put
  back to a time before that commit afterwards. The catalog then names an
  earlier file, and the file of that commit looks like that of one that was
  given up. `siglake catalog point` refuses it while its list is not in the
  store.
- **Rows that can still be in a table twice after a kill.** A server that has
  stopped at the record of another server under its log's name can still put
  rows in twice at its next start, which the other had committed before it, and
  so can the start of a server whose log directory was put back from an earlier
  copy: by the code it was so in every release before. What to do is under "The
  name of a log" in [docs/running.md](docs/running.md#the-name-of-a-log). Nor
  does a server stop where another writer, with a clock thirty days ahead, has
  taken its record out of the table meanwhile. And nothing takes out rows that
  are there twice already.
- **A database that hangs as it commits**, and not on a lock, is not ended by
  the bound. By the code, and not tried: a server has up to two more
  connections there for each table that is open, and a compactor one more for
  itself, until the database is through with them. Of a server that was killed
  then, the stop at another record is what keeps the rows from being put in
  twice.
- **Upkeep still fails at an old version without its manifest list where that
  version added rows**, and says how many (`... and is not gone past: it added
  ... rows, ...`). Those rows are most likely in the table twice, and stay so.
  Their writer was a server without a log, or one of 1.0.0 or 1.0.1, with a log
  or without: those two knew a commit by its snapshot alone. The way out by
  hand is in the guide, as before. That upkeep goes through does not say that
  no rows are twice: the version that first added them may have left the store
  before they were put in again. Upkeep fails as before, too, where only the
  aggregates of a version are gone (`names metadata/agg-...`), and in a table
  without a catalog.
- **A server's merge threads joined when it stops.** As in 1.0.4, a server that
  has no table of its own (`--sink null --tables-root ...`) lets go of its
  merge threads just as they end, each time it is told to stop. A crash of the
  C library there would cost no rows, by reading and not by a run, but the exit
  status and the last lines of the log.
- **A question that keeps a few rows in an order other than by time can end at
  one reader, and leave a sound peer out for some five seconds.** Only where
  readers are told of their peers. Such a question (`select body, service_name
  from logs where timestamp_ns >= ... and timestamp_ns < ... order by body
  limit 7`), over a time that begins and ends inside files and reaches into few
  of them, can have the parts of two readers name the same columns in another
  order. The reader that was asked then answers it alone, and asks that peer
  for no part of any question for some five seconds. **No answer is wrong**:
  ninety such questions gave what a reader without peers gives, in this release
  as in 1.0.3 and 1.0.4, which have the fault too. What is lost is the peers'
  help: with one such question a second at one reader of four, for twenty
  seconds, that reader had one peer or none for nearly all its other questions.
  The log says that the peer `gave no part of a question: it refused the part
  (... gives other columns than its cut says ...)`, and
  `siglake_query_parts_not_given{why="refused"}` goes up by one: **the peer is
  sound, and nothing is to be done to it**. With `--parts-from-mib` as it is,
  it was seen with four readers in 30 of 72 such questions whose time reached
  into three to five files of 494 MB, each one row group, and in none over a
  table made like it with row groups of 20,000 rows. Until it is mended: in our
  tests such a question stayed in parts where `timestamp` was selected as well,
  or `*`; with `timestamp_ns` it still happened. A question in the order of its
  time (`order by timestamp_ns desc limit 7`) is not among them: none of 1,104
  put a peer out.
- **A server of one table ends its start where a table of the catalog's is
  locked for longer than five seconds**, as by `VACUUM FULL` or a long
  migration. It was meant to wait. It says that `another session of the
  catalog's database has it locked`, and half a second later it ends with
  status 1 and `Error: the catalog at ... could not be reached a moment ago`,
  though the catalog is there. **No row is lost by it**: the server has taken
  no request yet, and what is in its log stays there. It takes nothing until it
  runs: what is sent meanwhile has to be sent again. Let what runs the server
  start it again: a start after the lock has gone goes on. 1.0.4 ended such a
  start after ten seconds, so a lock of eight seconds, which a start of 1.0.4
  waited for in a run, ends one of 1.0.5. A server that is running is not ended
  by such a lock: it takes rows into its log, and commits them once the lock
  has gone. `siglake compact` of one table waits, but where `--look-secs` is
  less than a second it ends in the same way. The five seconds are the default
  of `SIGLAKE_CATALOG_LOCK_SECS`. By the code, and not tried: with a higher
  number the start ends half a second after that many seconds, and with 0
  after ten, as in 1.0.4.
- **A role with a schema of its own that may not read one of the catalog's three
  tables gets a second, empty catalog, without a word.** By default Postgres
  looks first in a schema named as the role, where there is one. A program of
  such a role that is refused one of `iceberg_tables`,
  `iceberg_namespace_properties` and `siglake_keepers` in `public` makes all
  three in the role's own schema, and asks those from then on, also once the
  right is given. In runs `siglake catalog list` then printed nothing, with
  status 0; a reader was ready and answered `table ... not found`; and a server
  of one table ended its start with status 1 and `the catalog at ... has no
  table ..., and the files of one lie at ...`, with every file of the table
  unchanged (by the code a server of several tables that has none of its rows in
  the log starts, answers requests for that table 503, and says the same line in
  its own log). `SELECT schemaname FROM pg_tables WHERE tablename =
  'iceberg_tables'` names every schema that has one: more than one is a second
  catalog, unless it was made so on purpose. **Do neither thing that the
  server's line says**: by the code `siglake catalog point` as that role writes
  into the second catalog, and the way to a new table has the old one's files
  deleted. Give the role the rights that it lacks (`SELECT` on all three is
  enough for a reader; by the code a program that writes needs `INSERT`,
  `UPDATE` and `DELETE` as well), and add `options=-c%20search_path%3Dpublic` to
  the catalog's URL of every program of that role (after a `?`, or after an `&`
  where the URL has a `?` already): in a run the table was then listed and a
  reader answered its rows, and the role's own three tables stayed and were not
  asked. Where the role's own `iceberg_tables` has rows, the tables that they
  name are not seen from then on, and stay as they are: keep those rows, as they
  alone say where each is. That was not tried through a connection pooler. (To
  drop the role's own three mended it in a run too, where they were empty. They
  need not be: do not drop them where `SELECT count(*) FROM <that
  schema>.iceberg_tables` is not 0, and never without the schema's name, which
  can drop the catalog in `public`.) Where the rights are given before the
  role's first program connects, nothing is made. By the code every release
  since 1.0.0 has this, and 1.0.4 was worse, in a run: such a server made a new,
  empty table over the old one's files, without a word (a reader of the tables'
  owner still answered the old rows seconds later; by the code the upkeep of
  either table deletes the other's files in time). By the code it is the same
  where one of the three is not there at all: that was not run, and no way out
  of it was.

## 1.0.4, 30 December 2026

### New

- **A server says when it does not keep up with its merges of old files.** The
  files of days long past are put together, and late rows folded into their
  days, with what the ingest leaves of the machine, and a server that takes
  rows as fast as it can may put off more of that every second than it does.
  Every release did so, and nothing said it but one figure that nobody was told
  to watch: `siglake_old_rows_waiting`. The rows were in the table all the
  while and every question found them, over more files. Now a table is behind
  from the moment 500,000,000 rows (`--merge-old-behind-rows`) wait in it until
  fewer than half as many are yet to be merged. When that has lasted five
  minutes and as many still wait, or at once where its requests are refused for
  it, the log says so in one line, with what helps, and in another when the
  table has caught up, and `siglake_tables_behind` counts it: the figure to put
  an alert on. A compactor says it of its tables too. The rows of a merge that
  failed go on waiting until it has gone through, and have a figure of their
  own while it is not due (`siglake_old_rows_failed`): a table does not catch
  up by its merges failing, and the line in the log says how many of the rows
  that wait are of those and that they wait for what the merges fail for to be
  mended. "Is my server keeping up" in
  [docs/running.md](docs/running.md#is-my-server-keeping-up) has what to watch
  and what each number means.
- **A server can be told to take no more of a table's rows than it can merge**
  (`--merge-old-refuse-rows`, off unless it is given). Where as many rows of
  one table wait for merges of old files and folds, and none of those has
  brought them down for ten minutes (`--merge-old-refuse-after-secs`), the
  table's requests wait as they do for room and are then told to send again
  (429 with `Retry-After`, `UNAVAILABLE` over gRPC) until fewer are yet to be
  merged than at any time since as many wait, or fewer wait than the setting. A
  merge that ends does not lift it by itself: where as many wait still, all that
  came in those ten minutes beyond what was merged has to be merged first, and
  what is at work has not been. It is for a server that may be sent more than it
  can do the work of for hours, from senders that can keep what they have for as
  long: what it puts off then is the setting and what comes in those ten
  minutes, where otherwise it grows for as long as the rows come. Many rows that
  fall due at one moment, as a whole
  day's do when a row comes that is dated ahead, come down with every merge,
  and nobody is told to send again for them while they do. Nothing of such a
  request is taken and nothing acknowledged is lost, and the server's other
  tables are taken rows for as ever. But a sender that gives up after a time of
  its own, or has room for so much and no more, drops what it holds when a
  refusal outlasts that. The OpenTelemetry Collector's exporters give up after
  300 seconds unless they are told otherwise (`max_elapsed_time` under
  `retry_on_failure`), and by reckoning one refusal lasted up to 48, 189 and
  474 seconds on three servers: about as long as the server needs, once it
  takes none of the table's rows, to merge what came in the ten minutes beyond
  what was merged. It is longer on a server that is further behind, and where
  merges fail. Fewer seconds are more refusals and shorter ones, for the same
  part of the time; the guide has figures. The ten minutes have been in one
  load, of 3,000,000,000 rows with the setting at 200,000,000 and the
  catching-up below turned off: the table was refused once, for 31 seconds,
  when 642,600,000 rows waited, and every row was in it once.
  `siglake_refused_behind` counts the requests, and
  `siglake_tables_refused_behind` the tables. A server started with
  `--compactor` does not know what waits for its compactor and refuses nothing
  for it.

  **What is still open:**

  - A table in which as many rows wait as the setting when a server opens it,
    and up to twice as many, has its requests refused at once and until fewer
    wait, also where they fell due at one moment and are being merged. The
    server has no record of whether they were coming down before it was
    started. A named table that was closed for want of requests
    (`--table-idle-secs`, 300 s) or to make room for another (`--max-tables`)
    is opened so by its next request: closed while a day's rows were being
    merged, it is refused from there on until fewer wait than the setting.
  - As many rows that fall due before the last that did so are merged are
    measured by the fewest there were in between, and refused where the merges
    do not come to that within the ten minutes.
  - One merge or fold that takes longer than those ten minutes, on a small or a
    busy machine, is a table whose rows do not come down. Give more seconds
    there.
  - What a server finds waiting when it starts is not held against its senders
    where it is more than twice the setting: the table is taken rows for until
    a tenth of the setting more wait than the fewest since, and have for ten
    minutes. An earlier release may have left so many, and so does this one
    where more comes in the ten minutes, beyond what is merged, than the
    setting is. Nothing is kept of that between starts, so each start that
    finds as many, with nothing merged since the last, takes in as much again,
    and over starts there is then no bound. By reckoning, at a setting of
    500,000,000 and with 880,000 rows a second more than are merged,
    7,400,000,000 wait when a server that is started again each time it refuses
    has been so twelve times; at 2,000,000,000 it is 2,530,000,000 each time.
    Give a setting well above what comes in that time.
  - The tables of a server do not take turns for the memory of their merges.
    Where there is memory for one at a time, as in 8 GiB, a table whose
    requests are refused waits while another's merges are made one after
    another, and begins its own only if it looks, once in a commit interval, in
    the moment between two of them. By reckoning, and not by a run, that is a
    quarter of an hour in the mean, for as long as the other table has some
    due. And a table can be refused for no other reason: where many rows of two
    tables fall due together, the second's may wait until all of the first's
    are merged, and its requests are refused once the ten minutes are over,
    though the server merges all the while.
  - A fold that waits for the scratch disk to have room, or for its part of
    what folds may put by, keeps its place among the merges meanwhile, and what
    it was given of their memory: as many fewer of the merges that a refused
    table waits for are made. That is so by the code; it was not run.
- **The image and every archive of a release have the licence with them**,
  which those of 1.0.0 to 1.0.3 have not: `LICENSE`, `NOTICE`, and
  `THIRD-PARTY-NOTICES.txt` with the crates built into the program or the
  programs, their licences and their notices. In the image they are in
  `/usr/share/doc/siglake/`, in an archive in the directory
  `siglake-licenses`. An archive so has a directory beside its programs: to
  put the programs alone where the shell finds them, name them to `tar`, as
  [README.md](README.md#try-it) does. The notices are made while the programs
  are built, from the sources they are built from (`scripts/notices.py`), and
  no image is pushed and no archive published before it has been looked at for
  all three (`scripts/licences_check.sh`).

### Changed

- **A server catches up with its merges of old files before it takes more.**
  Beside an ingest that leaves no processor idle such merges had one place, and
  the folds of late rows none: they come after the merges, which never ended.
  So a server sent rows as fast as it took them put off more every second for
  as long as they came, on a machine that could do the work. Now, once
  500,000,000 rows wait in all its tables together (`--merge-old-behind-rows`),
  those merges and folds have as many places as `--merge-old-jobs` (4), no more
  than half of the processors, whether any is idle or not, until a tenth as
  many wait. Merges and folds then each have a place where there are two or
  more and the memory for both, and take turns where there is one, or memory
  for one, as in 8 GiB. The ingest is slower meanwhile: ten billion rows of
  ninety days, sent without a pause to a server of 16 processors, were
  acknowledged at 2.71 million a second where 1.0.3 took 2.83 million, 4%
  fewer. In three such loads no more than 540, 548 and 554 million rows waited
  at any time, where 1.4 and 2.1 billion waited at the last row in two loads of
  1.0.3 and more with every second; and the table was at rest 4.3 to 4.4
  minutes after its last commit in place of 45. A server that is sent fewer
  rows than it can take comes to that only where as many fall due at one
  moment, as a day's rows of a table that takes more than that a day may, and
  then for as long as they take to merge; a billion rows of either log
  benchmark never do, and are taken as fast as before. On fewer than four
  processors, or where `--merge-jobs` is 1 and the memory under 5.3 GiB, as it
  is there unless told, there is one place, as there was beside such an ingest,
  and catching up gives the folds their turn and nothing more.
  `--merge-old-behind-rows 0` has the merges wait for idle processors as in
  1.0.3, and a server then puts off as many rows as come.
  `siglake_old_merges_catching_up` is 1 while it lasts.
- **All the tables of a server together have no more merges of old files and
  folds at work than half of its processors**, or, where it leaves more of them
  idle than that, one and one more for every two that are; and one on fewer
  than four. Each table had such a count of its own before, up to
  `--merge-old-jobs` in all: with one table on four processors or more, or on
  eight or more with the default of 4, nothing is different. Several tables on
  a small machine had one each at once, and that is felt: on two processors a
  server took a third fewer rows a second with one of them at work. And a
  server of two or three processors that is at rest makes one at a time where
  it made two.
- **The folds of late rows have more of the scratch disk.** What the folds of a
  process may put by at one time (`--merge-fold-room-mib`) is a quarter of that
  disk unless it is told, or half of the memory where that is less, 32 GiB at
  the most, where it was 8 GiB however large the disk: folds of ordinary rows
  ask for four or five each, so they were made one at a time. It is never less
  than it was, and where what is put by is held in memory, or the process has 16
  GiB of it or less, or the disk 32 GiB or less, it is the same. A larger disk
  has more on it while folds run, up to 32 GiB; the log keeps its room before
  them where it is on the same one. A fold is given no more than three quarters
  of what that disk has free beside what the other folds and merges were given
  of it, on any disk now and not only on the log's, and waits for other folds to
  end where it would have less than it asks for: so on a disk that is nearly full
  they are made one at a time as before, however large it is. That a volume is
  limited to less than its disk, as an `emptyDir` with a `sizeLimit`, is not
  seen. Where the process has more than 16 GiB of memory folds may have more
  there than the 8 GiB they had, up to half of the memory, a quarter of the disk
  and 32 GiB: raise a limit that does not hold that and what merges put by
  beside it, or say the room by hand (`--merge-fold-room-mib`, 8192 for what it
  was). What goes for any limit is under "Rows that come late" in
  [docs/running.md](docs/running.md). The most that the rows of one fold may be
  written out is 64 GiB as before, unless a room is told. A fold that waits for
  its part is counted now (`siglake_folds_waiting_for_room`,
  `siglake_fold_rows_waiting_for_room`), and the log says it once one has waited
  for a minute.
- **A merge of old files that waited for another table's begins once it can.**
  The merges of old files of all a server's tables need together no more than a
  quarter of its memory, unless there is but one, and one for which there was
  no room began at its table's next commit, or as another merge of the same
  table ended. A table that took no more rows had neither, but for one look
  half a minute after its last: its old files, and its late rows, then stayed
  as they were until the server next looked over the store, every ten minutes,
  and for good where another server keeps the table or `--upkeep=false` is
  said. Now it is looked for once in each commit interval, five seconds unless
  told (`--commit-interval-secs`).
- **A table is read anew after a merge of it has failed.** Its files may have
  been merged meanwhile by another server, which had taken this one for gone
  (`--merge-left-secs`), and have left the store since. Where a catalog keeps
  the table, or `--upkeep=false` is said, a server learnt of that only with the
  next rows for the table: until then it tried the merge again every five
  minutes, and it failed each time.
- A table whose files could not be listed, as where the store does not answer
  for one of its manifests, is planned for merges again by its server at the end
  of the first commit interval that ends ten seconds later or more, though
  nothing comes to it. It was at its next commit, at the end of a merge, or
  once in each commit interval for as long as the look at a table gone quiet
  had not been made; and a table whose senders are told to send again may have
  none of these.

### Fixed

- **A look at the attributes that a full reader refuses says what helps.** Past
  `--memory-full-mib` a reader gives no question more memory, however little it
  asks for, and a look at a table's attributes was told there to ask for a
  shorter range, which was refused as well. It is told now that the reader is
  full, and to ask again later. The status (507) and the kind (`memory`) are
  what they were.
- **The reader's threads are joined when they end.** A few were let go of just
  as they ended, which the C library of some systems (glibc 2.34) can crash at:
  those that take requests and those that answer other readers' parts, as a
  reader exits; the one that has the allocator give memory back; and the
  threads of long questions (`--long-threads`) and of reads (`--io-threads`)
  of a reader that ends without having served. A reader that is told to end
  still does so within the 30 seconds it gives the answers under way: for its
  threads it waits two seconds at the most, out of those, and not at all for
  those of long questions.
- **Said in the documents and in the help**: that `--ingest-memory-mb` is half
  of the memory at the least, and a target that merges wait ten seconds for and
  no longer; six of the reader's metrics by their whole names, one of which
  stood nowhere (`siglake_query_unwell_at`); that a question which needs a
  damaged file of a table is answered 500, kind `failed`, with the file's name,
  and `siglake sql` then ends with 1; and what the 413 of `/mcp` counts.

### Not in it yet

- **A table that its catalog no longer names is made anew over its old files,
  and those are then deleted.** A program that makes tables asks the catalog for
  the table's row. Where there is none it makes a new table in the same place,
  version 1 and without a row, though the old one's files lie there. To upkeep
  they are files that no version names. At its first look, ten minutes after the
  start unless told (`--upkeep-interval-secs`), it deletes every data file,
  index and manifest among them that was stored more than a day before the new
  table was made (`--upkeep-orphan-secs`), and the younger ones later, as they
  come to be a day older than the oldest version kept. The rows are gone with
  them, and nothing in this release brings them back. Every release since 1.0.0
  has it, by reading; it was seen in runs of this one.

  The row is missing where the catalog's database was restored from a copy older
  than the table; where an empty database stands in place of the old one, or
  `SIGLAKE_CATALOG` names another (a program makes the catalog's own tables
  there by itself, and does not say so); where the table is asked for by another
  name than it had (`--catalog-table`, `SIGLAKE_CATALOG_TABLE`); and after
  `siglake catalog forget`. The last was tried, and a row deleted by hand in the
  database; the others are so by the code.

  In the runs the table was made anew by a server that is given its place
  (`--sink`), as it started, and by a server of several tables
  (`--tables-root`), as it started without `--new-tables`, because rows of the
  table were left in its log. A server that has the table open when the row goes
  comes to the same: it took two more rows and acknowledged them, ended itself
  at their commit (`commit failed: metadata version 5 exists but cannot be
  read`), and made the table anew when it was started again. By the code a
  server with `--new-tables` makes it too when a request names the table, and so
  do `siglake create-table` and `siglake create-workspace`. A compactor makes no
  table, but its upkeep deletes as a server's does once the table has been made.
  One that was running already looks when its own next look is due, and not ten
  minutes after the start: in a run it was told to look every 5 seconds, said
  nothing for the minute in which the row was missing, and deleted the old data
  files, with their indexes and manifests, two seconds after the server had made
  the table anew.

  The runs, with the catalog in a Postgres and the table on a disk of the same
  machine: 15 rows were committed in three commits, the server was stopped, the
  row was taken out by `siglake catalog forget` or by a `DELETE`, and the server
  was started again, told to look every 5 seconds and to delete what is 60
  seconds older (`--upkeep-interval-secs 5 --upkeep-orphan-secs 60`). After the
  first look all three data files were gone, with their indexes, manifests and
  lists. Rows that waited in the log were put into the new table and were all
  that it held. In one more run upkeep was left at its default times, and the
  files were dated 25 hours back by hand, all but one data file. The first look
  came ten minutes after the start and took the two old data files, 8 of the 15
  rows, and every index, manifest and list of manifests. The young one stayed,
  in no version that the catalog knows. A table in a bucket was not tried.

  The server gave no warning. Its log had `iceberg table … at metadata
  version 1, 0 rows`, as it has a line like it for every table at every start,
  and nothing of what was deleted, which is only counted
  (`siglake_upkeep_orphans`). `siglake catalog where` named version 1. A reader
  started then said that the table had no rows. One that had been running said,
  while the row was missing, `could not look for a newer version, and looks
  again each time: there is no table at …`: that was the only sign. It went on
  saying 15 when the files were gone: what it counts proves nothing.

  To keep from it:

  - **Do not use `siglake catalog forget` on a table whose rows are wanted.** It
    is no way to rename, move or mend one. `siglake catalog register` does not
    take the table back, by the code: it takes one that is kept by the names in
    its own directory, which a catalog's table is not.
  - **Ask a database that was restored, moved or made new for each table before
    a server is started on it or a table made**: `siglake catalog where
    <namespace.table>`. Servers and compactors that run on it already are killed
    first (SIGKILL), and kept from being started again. For a table without a
    row the command ended with 1 and said `the catalog at … has no table …`.
    Start no server then, and make no table, until the row is there again.
  - **Where that is not certain, start servers and compactors with
    `--upkeep-orphan-secs 0`**: nothing is deleted then for being named by no
    version. In a run with it the table was made anew all the same, and after
    four looks all of the old files were there. (Of a compactor that is so by
    the code.) What failed tries have left in the store stays as well. Take the
    setting out again only when every table has been seen to hold its rows:
    where one was made anew, the old one's files are deleted from then on.
  - **Do not run `siglake upkeep` with `--orphan-secs 0` there.** For that
    command the 0 means the contrary: in a run it deleted all of the old data
    files at once, some of them seconds old, with their indexes and manifests.
    Without `--orphan-secs` it leaves them, by its help and the code.
  - **Where a start says `version 1, 0 rows` of a table that had rows, kill
    every server and every compactor of the table (SIGKILL), keep whatever
    starts them again from doing it, and start nothing on the table**: until
    upkeep's next look the old files are all there. A server that is only told
    to stop commits what its log holds before it ends: by the code here into
    the new table, as one did onto the earlier version in a run of a table that
    was set back. In two runs the server was killed, the row was pointed at the
    old table's file by hand, the two lists of files that readers go by were
    deleted, and after the next start the 15 rows were there again. So they
    were where the row was put back before anything had been started. The steps
    are in
    [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back),
    under "When the catalog's database is put back".

  The mend, in 1.0.5: no table is made where the files of another lie.
- **A catalog's database that is put back to an earlier state takes rows out of
  its tables.** Which version of a table is its newest is said by the table's
  row in the catalog and by nothing else. A database that was restored from a
  copy, or that goes on from a copy which was behind, names an earlier one. A
  server or a compactor takes that for another writer's commit and makes its
  next one on it. The rows committed after that earlier version are then not in
  the table, though every request was acknowledged, and they are no longer in
  their server's log either: it lets go of rows as it commits them. Every
  release since 1.0.0 has it, by reading; it was seen in runs of this one.

  The first run, with one server and the catalog in a Postgres: 7, 5 and 3 rows
  were committed, one after another, and while the server ran the table's row
  was set back by an `UPDATE` to the version with the first 7. That stands for a
  restore or a failover: no database was restored in it or failed over. Two rows
  sent next were acknowledged and committed on the earlier version. The table
  then held 9 rows, and the 8 committed since the first 7 were out of it.

  Nothing said so. The server's log had no line about it.
  `siglake_commit_conflicts` counted one more, as it does whenever another
  writer was first. Stopped and started again, the server printed the version
  and the rows it found (`iceberg table … at metadata version 3, 9 rows`), which
  it compares with nothing. A reader that had been running went on answering 15,
  as it does by the code until the table has passed the version it knows, and
  readers started since answered 9. Nor does the version show it once the table
  has come to the old number again: in another run the one said 15 rows and the
  others 14, all at version 4. The request of the 5 rows, sent again to the same
  server, was answered 200 with the words that its rows are in the table once,
  and they were not: a server knows what it took for ten to twenty minutes
  ("Requests sent again" in
  [docs/running.md](docs/running.md#requests-sent-again)) and does not look into
  the table for it. Started with `--remember-requests 0` it took that request.

  It is so silent only for a state that the table left less than some 32 to 42
  minutes ago, unless upkeep is told otherwise. The metadata of a version is
  deleted once another has stood in its place for that long
  (`--upkeep-keep-secs`, and the time to upkeep's next look). A database put
  back further names a file that is gone. By the code whatever starts on the
  table or commits to it then says so (`the catalog names … for …, which is not
  in the store`), nothing is committed or deleted, and what a server takes stays
  in its log.

  The table can be put forward again by hand to the version it was at. In two
  runs the server was killed after the row had been set back, the row was set
  forward by a second `UPDATE`, and the server started: every row was there, in
  the second run with two that it had acknowledged between and had only in its
  log. In a third the server was told to stop in place of being killed: it
  committed those two onto the earlier version as it left, and said nothing of
  it. Once something is committed there, the table has two lines of versions,
  and no command makes one of them. By the code the files that only the later
  versions name are deleted once they are a day older than the oldest version
  kept, and files that both lines name 32 to 42 minutes after a merge, or a
  commit of upkeep's own, on the earlier one has replaced them. While no server,
  no compactor and no `siglake upkeep` runs, nothing is deleted.

  Where the second line has come to the old number, the row is not enough. In
  one more run three commits of 2 rows followed on the earlier version and made
  a second version 3, a second version 4 and a version 5. Each commit writes a
  list of the table's files under its number, over the one that is there, and a
  reader goes by the number alone. With the server killed and the row set to the
  first version 4, the next start said `version 4, 15 rows`, and both readers
  started after it answered 11, from the second version 4. Nothing said so. With
  those lists deleted before a start, a new reader answered 15, and one started
  after two more rows 17. A reader that had run on through it went on saying 13,
  at version 5, beside others that said 17 at version 5. So the lists go before
  anything is started, and **every reader is started again**: the steps in the
  guide have both.

  To keep from it: give the programs a database that keeps every change it has
  answered, through a crash and through a failover. Where one was put back all
  the same, kill the servers and compactors that run on it (SIGKILL), keep
  whatever starts them again from doing it, and start none of them before its
  tables have been looked at. How, and the way forward, is under "When the
  catalog's database is put back" in
  [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back). A
  restart by itself brings no row back.

  The mend, in 1.0.5: a program does not go down to a lower version than the one
  it holds.
- **Where `SIGLAKE_CATALOG` sends what is only read to a copy that lags, a
  commit can delete its own list of manifests.** Let it name the database that
  takes the writes, as "What it needs" in
  [docs/running.md](docs/running.md#what-it-needs) asks: asked directly, the
  database does not lead to this. It takes a commit that was made and whose
  answer was lost, and a copy that half a second later or more still names the
  version before. The program then takes its commit for not made, tries again,
  finds it once the copy has caught up, and deletes what its earlier tries had
  stored. Until that is mended no server or compactor can open the table
  (`manifest list … is missing` or `table aggregates … are missing`), by the
  code only the one whose commit it was, as a rule, can still commit to it, and
  other engines cannot read it. No row is lost by it, in the tests and by the
  code. Siglake's readers go on answering by the table's list of files, but not
  with `--no-file-list`, nor for a table that has no such list (more than
  200,000 files listed one by one). The program itself says only `commit of
  metadata version … failed, and is tried again each half second`, as after any
  lost answer. Where a copy is asked, take then, before anything is stopped, the
  file that `siglake catalog where` prints, and see whether the `manifest-list`
  of its current snapshot is in the store. If not, the table is in this state.
  If it is, look again once `where` prints a later version than the one in that
  line, as after the next commit of rows: by the code the list can still be
  deleted until then, and no wait of some minutes is sure to be long enough.

  **Copy two files to mend it, and until then stop none of the table's servers
  and compactors.** Of each of the two that are missing the last try's is still
  in the store, and holds the same. Its name is the missing one's, which the
  error gives, but for the number after the snapshot's id: that is higher.
  Where it is 1, and 0 in the missing one, copy
  `metadata/snap-<id>-1-….avro` to `metadata/snap-<id>-0-….avro` and, where
  there is one, `metadata/agg-<id>-1-….json` to `metadata/agg-<id>-0-….json`.
  Copy both at once: an error names only the first that it misses. By the code
  no program has to be stopped for it, and those that wait for the table go on
  by themselves.

  The next commit of rows or of a merge by the program whose commit it was
  makes the table whole as well, but it may not come: a compactor can have no
  merge due, and a server of several tables closes a table that no request has
  named for five minutes, and then cannot open it again. Where it has come,
  copy the two files all the same. Without them upkeep deletes nothing more of
  the table, by the code from 32 to 42 minutes after the lost answer on, and
  says so at every look: `version … names …, which is not in the store`. A
  server counts that in `siglake_upkeep_failures`; `siglake upkeep` prints it
  as `error` and ends with 0. **Do not go back to the version before**: if the
  commit was one of rows, that takes them out of the table, and no log has them
  any more. (Step 3 of "When the catalog's database is put back" in
  [docs/running.md](docs/running.md#when-the-catalogs-database-is-put-back) has
  this exception.)

  It was seen in tests of the next release and of this one's code, with a
  Postgres as the catalog and the old answers put in by the test: one could be
  enough, after rows and after a merge, and the table was whole after the same
  program's next commit, and after the two copies. A server of this release with
  one table was then run so, each case once or twice. It lost the answer to a
  commit of 3 rows after 12 and ran on, and its write-ahead log held the 3 no
  longer. A reader started then answered 15, and one that found no list of files
  did not answer. After the server's next commit both answered whole, and it
  could be started again. After two such commits `siglake upkeep --keep-secs 0`
  came to that version and said that the table is damaged; after the two copies
  it went through, and both readers counted every row. Stopped before its next
  commit, it ended at its start with the first of the two errors. After the two
  copies it started, with all 15 rows. With the catalog put back to the version
  before, and no copies, it started with 12: it was the going back that lost the
  three. A server with `--tables-root` and one table, told to close it after 3
  seconds without a request, did so after such an answer was lost, answered 503
  to both later requests for it, and ran on. Neither a compactor nor a database
  with a copy that lags was run so. By the code it can be worse where an older
  answer can follow a newer one, as where reads go now to a copy and now to the
  database itself: that program may then not be able to commit either, readers
  may fail, and there may be nothing to copy that fits. The mend comes in 1.0.5.
- **The rows of a commit that outlives its server.** A server that keeps its
  log and is killed while a commit of it waits in the catalog's database can
  leave that commit's rows in the table twice. The next start asks the table
  once which rows of the log it holds, and reads the others back. If the old
  commit is made after that, its rows are committed a second time. Every
  release since 1.0.0 has it, by reading; tests show it in this one, in two
  halves: a server with its catalog in memory (7 rows acknowledged, 14 in
  the table), and a commit that a Postgres made after its client had gone.
  The entry after this one is another fault, of a program that goes on
  running.

  It takes a database that answers reads and holds back the table's row for
  longer than the server takes to start again: a session left open with a
  lock on it, or a database that hangs as it commits. Siglake holds the row
  no longer than one commit takes. But while the row is held a server that
  is told to stop does not leave, and is killed when its grace is over.

  What is doubled is one commit for each table whose commit was waiting: as
  a rule what the server took in one commit interval, five seconds unless
  told, and more where the commit before it had been held up, or where it
  was the first after a start that read a long log back. Nothing says so.
  Commits that wait are safe, and the server goes on taking rows: leave it
  running until the database takes writes again. If it was killed, see that
  none of its statements is left in the database before it is started again.

  The first test starts a server twice in one program, on one directory of its
  log and with the catalog kept in memory. Seven rows are taken and
  acknowledged, their commit is sent, and no answer to it comes. That server
  is not killed: it waits for the answer and does nothing more. A second one
  starts on the log and reads the seven rows back, and the first commit is
  made right before the second server's own. The table then held 14 rows in
  two files. Where the first commit was made before the second start, or
  never, it held 7. The second test sent the statement by which this release
  commits, once, to a Postgres 17.12 with no limit set on how long a statement
  or its wait for a lock may take, which is how it comes. It waited for the
  table's row, which another session held, the connections it had come by were
  closed, three seconds later it still waited, and when the row was let go it
  was made. The two were not run as one. Nothing was tried with a database
  that hangs as it commits, with a standby, with a pooler in between or with
  another version of Postgres, and nothing with a table without a catalog,
  where the same lines decide.

  A commit holds the rows its server had ready when it began, and each
  later try of it sends the same: what comes in while it waits is in the
  next commit, and is not doubled. Of several statements that a server left
  for one table one at the most is made. Both by the code.

  To keep from it:

  - **Do not kill or restart a server because its commits stand still**, nor
    begin an upgrade then. It takes rows into its log meanwhile, up to
    `--max-uncommitted-mb`, and commits them when the database takes writes
    again ("When the catalog is away" in
    [docs/running.md](docs/running.md#when-the-catalog-is-away)). But go on
    to the next two points soon, in their order: by the code each try leaves
    its statement and its connection in the database until the row is let go,
    one more every ten seconds or so from each server, and a database takes
    only so many connections. That was not tried.
  - **If a server was killed all the same, end what it left before the row
    is let go**, and best before it starts again. In `pg_stat_activity` the
    commit that waited was `active` and waited for a `Lock`, its text
    beginning `UPDATE iceberg_tables SET metadata_location`. Ask as the role
    that the servers use or as a superuser: another role may not be shown the
    text. As a rule several wait: by the code a server that has had no answer
    for ten seconds sends its commit again on a new connection, and the
    statement before it stays. Note first what `pg_blocking_pids` says of
    each: the next step needs that, and it cannot be asked of a statement
    that has ended. `pg_terminate_backend` and `pg_cancel_backend` were each
    tried once on such a statement whose program had gone: it ended, and was
    not made when the row was let go. Take the first: a program has one
    connection for all its tables, and by reasoning the second leaves what
    was sent on it behind that statement to be made. End every statement of
    that form, not the first alone: by the code one of those that are left is
    made when the row is let go, and a server that still runs sends its own
    again. Where the killed server has started again already, as a pod does by
    itself, it is not too late while they still wait for a `Lock`: that is by
    reasoning, and was not tried.
  - **Only then end what holds the row.** In the trial one commit waited, and
    `pg_blocking_pids` of it named the session that held the row, which was
    `idle in transaction`. Of several that wait it may name another of them,
    which was not tried: what holds the row is the session it named that is
    none of these commits itself. See whose session it is first: what it has
    not committed is lost with it. With that session ended
    (`pg_terminate_backend`) the commit that waited was made within 0.3
    seconds, although its program had gone. By the code a server that still
    runs needs no restart then.
  - **A `lock_timeout` for the role that servers and compactors use** closes
    it where a lock holds the row, but for a start within seconds of the
    kill. With `ALTER ROLE … SET lock_timeout = '5s'` the statement that
    waited was ended after 5.1 seconds and was not made. A role's setting
    holds for the connections made after it, and a program makes no new
    one while it has one: set it before the programs are started on this
    release, or start them again at a time when commits are made. By the
    code no statement of a server or a compactor waits for a lock by right
    for longer than another's commit takes, and a commit that the database
    ends so is tried again half a second later. It costs something where a
    lock shuts reads out too, as `VACUUM FULL` takes one. By the code a
    reader under the same role then goes on answering for the tables it
    holds, but fails a question about one it has let go of
    (`--tables-kept`), which without the setting it answers from the version
    it last saw; and a server that starts with rows in its log can end,
    where without the setting it stays up and waits. Where the database
    hangs as it commits, and not on a lock, the setting does not help: that
    is by reasoning, and was not tried.

  To see that it happened, by the code: the log of the run that was killed
  says of a commit that it `failed, and is tried again each half second`, if
  it had waited ten seconds by then, and from there to its end, every ten
  seconds or so, `the catalog did not answer in 10 s: its connection is let
  go`; the next start says `replayed … wal segments`; and on a table with one
  writer `siglake_commit_conflicts` counts one. For as long as versions are
  kept (32 minutes unless told) the table's metadata shows more. The start
  prints the version it found (`iceberg table … at metadata version …`). In
  the versions after that one (`metadata/<version>-….metadata.json`) look at
  the property `siglake.wal.<name>` of this log ("The name of a log" in
  [docs/running.md](docs/running.md#the-name-of-a-log)): one version sets it
  with a time before the start, and a later one sets it anew, with a time
  after the start, and names a segment that the first named. The rows that the
  first of the two adds are the ones that are there twice. That is nearly a
  proof and not one: an entry may name the segments of an earlier commit again
  while their files are not deleted yet. Once those versions are gone only the
  rows tell. On the table the first test leaves, a question that grouped the
  rows by their times, trace, span, service, severity and body and counted
  them gave the seven rows, each twice; it cannot tell them from rows that a
  sender sent alike.

  There is no way to mend such a table in this release. No command takes a
  file or a commit out by its name, and once a merge has taken the two
  files their rows lie in one file with others. The rows go when the
  table's retention takes them, and stay where it has none.
- **A commit that its writer does not know again.** A program that is cut off
  from the catalog just as it commits, for minutes, while others go on
  committing to the same table, can take its own commit for another's when it
  is back. Upkeep of the table then fails until someone acts, and the rows of
  a server started with `--no-wal` can be in the table twice, or leave the
  table so that it can no longer be read while commits go on landing. It was
  found by reading, and by reading every release since 1.0.0 has it. Tests
  show it in this one.

  A program that commits to a table kept in a catalog, and gets no answer to
  a commit that was made, asks again half a second later, finds the table
  ahead of where it began, and knows its commit by its snapshot in the
  table's newest metadata. That metadata holds the last hundred snapshots,
  and none that was replaced longer ago than versions are kept
  (`--upkeep-keep-secs`, 32 minutes). A writer whose snapshot has left it by
  the time it looks takes its own commit for another's.

  The tests keep the catalog and the store in memory: a commit is made, its
  answer is held back, a second writer makes newer versions of the table, and
  the first is then told that its connection was lost. Five kinds of commit
  were tried: rows that a server took through its log, rows without a log, a
  merge, a drop of rows past their keeping and a gathering of settled
  commits. With 99 newer versions each of the five is known again. With a
  hundred, only the rows taken through a log are. Where versions are kept for
  no time two newer versions are enough: that was tried with a merge and with
  rows without a log. Nothing was tried with a database, with a program as it
  runs or with a network that is cut, and no question was asked of any of
  these tables.

  What it leaves:

  - **A merge, a drop and a gathering** are told that another writer has
    replaced their files, and delete what they had written for the version
    that was made: its manifest list and, but for a drop, its aggregates. The
    table keeps that version. No row is lost or doubled by it, and the newest
    version is whole. But upkeep of the table then fails at every look
    (`version … of … names objects that are not in the store`, counted in
    `siglake_upkeep_failures`): the version before that one and all from
    there on stay in the store, with their files. In the tests upkeep kept
    versions for no time. At the default it comes to that version 32 minutes
    after the commit, and up to ten more until its next look, by the code;
    until then only the program that was cut off says anything, in its log
    and, of a merge, in `siglake_merge_failures`. A server that keeps its log
    is not spared this: its merges, drops and gatherings bear no entry of the
    log. A fold of late rows is committed as a merge is, by the code; none
    was tried.

    The way out is the one that "Upkeep that deletes nothing" in
    [docs/running.md](docs/running.md#what-to-watch) gives for a version that
    is not the table's newest: the metadata of that version and of those
    before it that are still in the store, taken away by hand (of version 4
    of a table in a catalog, `metadata/00004-….metadata.json`). In the tests
    upkeep went on at its next look after that, after a merge, a drop and a
    gathering alike, and retired every version that was due, and the newest
    version was whole before and after. What the versions taken away alone
    named is deleted later, with the files that no version names
    (`--upkeep-orphan-secs`, a day later unless told). It was not tried while
    other programs commit, nor with `siglake upkeep` as a command.
  - **Rows committed without an entry of a log**, as those of a server
    started with `--no-wal`, are committed a second time, and the writer is
    told that the commit is made. A server that keeps its log, as every
    server does unless told, knows its commits of rows by the log's entry in
    the newest version: such rows were in the table once after a hundred
    newer versions. By reading, 1.0.0 and 1.0.1 did not look for that entry,
    and a server with a log would commit such rows twice there as well: one
    reason more to leave those two releases. What follows for rows without an
    entry depends on what became of their file meanwhile, and how a table is
    put right after any of the four was not tried:
    - No merge has taken the file: the table names it twice, and by its own
      count holds those rows twice. What was written for the version that
      first had them is deleted as above, and upkeep fails at its first look
      (`names … twice: the table is damaged, and nothing of it is deleted`).
    - A merge has taken it, and the version that first had the rows is still
      in the store: the old file stands beside the merged one. The rows are
      there twice and no file is named twice. Upkeep fails with the words of
      a merge (`names objects that are not in the store`), and the way out
      above sets it going with the rows still there twice and nothing that
      says so.
    - That version was retired before the writer came back, which takes a
      writer away for longer than versions are kept, and a merge took the
      file between the two: the rows are there twice, and upkeep goes
      through. One look of upkeep says so, once: a line in its log for each
      object of that commit that it leaves, in the tests the data file and
      its manifest (`… has …, which the newest version has too or …: the file
      is left`), and `files_in_doubt` in what `siglake upkeep` prints.
      `siglake_upkeep_failures` does not rise, by the code.
    - The merge came first and upkeep has deleted the file, the writer again
      away for longer than versions are kept: the second commit lands all the
      same, and names a data file and a manifest that are not in the store.
      Upkeep fails at each look, at the version that is the newest then
      (`names objects that are not in the store`), and deletes nothing: the
      way out above is not for this table. Once another program has committed
      after it, the table's files can be listed neither by its manifests nor
      by its lists of files (`manifest … is missing`): it is the whole table
      that cannot be read, and not the lost file alone, while commits go on
      landing. By the code, a reader that had read the table before goes on
      answering from the version it has, and says `could not look for a newer
      version` in its log; one that had not fails every question about it;
      and no other program merges the table or drops its old rows.
  - **A table without a catalog** knows a commit by its version's name for as
    long as that version is in the store: each of the five was known again
    after a hundred newer versions, none of them retired, and upkeep went
    through. Once that version and the next are retired, rows without a log
    are committed twice there as well, with any of the four ends above but
    the second: the last two were shown, the first is so by the code. It is
    named under 1.0.2 ("Not held yet").
  - **A retention that is set, term packs that are named and an expiry of old
    snapshots** add no snapshot. By the code they are looked for in the
    newest version and made there only if they are not in it, over what
    another program set meanwhile; where they are in it, the writer answers
    that it changed nothing (`siglake retention` prints `"changed": false`).
    That was not tried.

  One answer lost by itself does not do it at the default settings. The
  writer asks again after half a second, or after ten and a half where the
  connection went silent, with up to five more for a new one. A hundred
  versions take one server that commits every five seconds some eight
  minutes, and ten such servers under one; each merge is a version more. A
  table that is given more than six versions a second, or whose versions are
  kept for less than about 16 seconds, has no such margin. It takes a program
  that is cut off from the catalog, or after it from the store, or held up,
  alone and between a commit and its answer, while others go on committing to
  the same table: for as long as they need for a hundred versions, or for
  longer than versions are kept. That is by the code and not by a run.

  Until it is mended: do not start a server with `--no-wal` on a table in a
  catalog that another program commits to, a compactor or a second server,
  nor on a table without a catalog if its commits can be held up for longer
  than versions are kept. Put an alert on `siglake_upkeep_failures` that goes
  on rising. It comes late, as above, it rises too while the catalog or the
  store is away, and it does not see every table with rows twice. So look as
  well into the log of a program that was cut off or held up. By the code
  none loses a commit so without saying `commit of metadata version … failed,
  and is tried again each half second`, which it also says of a short outage
  that does no harm. A merge lost so is counted in `siglake_merge_failures`
  and says `could not put what it made in its sources' place: another writer
  has taken a commit of it out of the table`. Where the program is a server
  without a log, count the table's rows of that time against what was sent.
  The mend, in 1.0.5: a writer that got no answer settles whether its commit
  was made before it does anything else.
- **A question given up for memory that had only to wait its turn.** The parts
  of a step that ask for room before they make much of each row, and those of a
  grouping before its table grows or its groups are written out, take turns
  where there is not room for all of them at once ("What a reader holds" in
  [docs/running.md](docs/running.md#what-a-reader-holds)). One is to be given
  up only where none of the others has room, or once it has waited five
  seconds. But whether one has is read a moment after the look for room. Where
  the last of those that had it is done between the two, the look has found no
  room and nobody is left to wait for, and the question is given up (507, kind
  `memory`: "... was to make N MiB at one time ..."), though what was promised
  to the part in its way has just been given back. No answer is wrong by it,
  and `siglake_query_memory_steps_refused` counts these with the others.

  Ask such a question again as it is: it may be answered. One that is given up
  each time has to ask for less, as the refusal says, or wants a reader with
  more memory. The fault comes only where the reader has not the room left that
  the parts that ask at once ask for together, of one question or of several.
  A grouping given up so was not seen: that is by the code.

  How often a reader at its ordinary work does this is not known. In a trial
  one question made for it was asked a thousand times, one after another, of a
  trial build of the reader's library inside a test program, which has the
  system's allocator and not the reader's own, and not of a reader that was
  started: sixteen parts that each ask for 96 MiB at a time, with the mark
  (`--memory-full-mib`) set by hand above what the program held. With sixteen
  threads and the mark 1,000 MiB above, it was given up so 141 times, with
  four threads and 500 MiB 32 times, and with the mend not once in a thousand
  of either. Those figures are that program's, with the mend as without it,
  and not a reader's: what a started reader does at the same marks was not
  tried. It was found by a test of the reader that failed so once in several
  thousand runs. 1.0.3 has it too, by reading; in 1.0.2 and before no step
  asks for room so.

  The mend, in 1.0.5: who has room is read before the look, so that a part that
  is done in the middle of it is waited for all the same. It does not follow
  that the question is then answered. Once a part has waited its five seconds,
  and where the reader itself holds too much for even one part, it is given up
  as before.
- **A server's merge threads joined when it stops.** A server that has no
  table of its own (`--sink null --tables-root ...`, as
  [README.md](README.md) starts it) lets go of its merge threads just as they
  end, as the reader did of threads of its own (above), each time it is told to
  stop: seen at each of five stops, all of which ended with 0. By reading,
  every release since 1.0.0 does so. It happens when every table has made its
  last commit. So a crash of the C library there would cost no rows, by reading
  and not by a run: it would cost the exit status, which would be that of a
  crash, and the last lines of the log (`stopped, ...` and `final: ...`). It is
  left for a later release, since it changes how a server stops.

## 1.0.3, 27 December 2026

### Moving from 1.0.2

- **A reader plans for three seconds and no longer for ten**, unless it is
  told: `--max-planning-seconds` is 3. At 10 one question of 700 bytes could
  end a reader of 8 GiB ("What a question may take" in
  [docs/sql-endpoint.md](docs/sql-endpoint.md#what-a-question-may-take)). Each
  bound that goes by that setting is three tenths of what it was, so questions
  near one are refused (400) that 1.0.2 answered: a sum of more than some
  1,730 columns, a list of more than 19,300 values that rows are filtered by,
  more than 450 joins, with those of a `with` counted wherever it is named,
  and more than 3,000 sets of columns to group by. The words of a refusal name
  the setting, and the page has a table of the most that pass at each. Chains
  of `with`s that clean a column one upon another are not among them: many
  more steps of those are answered than before, and so are long chains of `or`
  and `and`, below.
- **Rows are sorted and parted by fewer keys at once**, at
  `--max-planning-seconds 10` too: some 4,300 attributes at 3 and 7,900 at 10
  to sort by, and 350 and 640 for the `partition by` of a window. 1.0.2 let
  through a sort by 14,400, which was planned for 30 s, and a window parted by
  1,000, which took 24 s.
- **A long sum, or a text put together of many, is refused sooner** beside
  another column that is selected or grouped by, and where a condition holds
  something equal to a value: some 760 terms pass at 3 and 1,140 at 10 (`select
  a + b + ... as k, body from logs`), and 430 and 650 of them with `where
  log_attributes['k'] = 'x'`. Of `coalesce`s of an attribute it is 340 and 510,
  190 and 290, and 45 and 62 where a window parts its rows by them. 1.0.2 let
  through a sum of 1,998, which took 14 s to plan, and a window over 80
  attributes, which took 13: twice as many take six to sixteen times as long
  there. By itself such a sum is bounded as said above.
- **A filter on a column that many `with`s made may fail where 1.0.2 answered
  it**, if a value of the column cannot be made in a row that the filter would
  have passed by: a `cast` of a text that is no number, or of a number too
  large for its type. It is worked out for every row now where it is long, and
  then asked. The words are those of any such value (400); `try_cast` makes a
  null of it. Of 307,430 made-up questions of one to eight `with`s four failed
  so. `--max-filter-parts 0` plans such a question as 1.0.2 did; with that and a
  `--max-planning-seconds` above its default of 3, one question can end a
  reader of 8 GiB, as one could end 1.0.2's.
- **Move what runs a table's upkeep first**, the compactor or the server
  that keeps the table, then the writers; readers at any time. Until it is
  moved, its looks delete by lists of files without a sum, which one changed
  bit can make name another file; moved, it writes them again with a sum at
  its first look ("Upkeep deletes nothing by a list of files that has no
  sum", below, and [Moving to 1.0.3](docs/running.md#moving-to-103)).
- **A reader keeps 4,096 of the tables it finds through the catalog**, unless
  told (`--tables-kept`), and no more of them than one part in 32 of its
  memory holds (`--tables-kept-mib`): past that those asked about longest ago
  are let go of, where 1.0.2 kept every one, and the next question about one
  pays what a first question pays. What a reader with a catalog gives its
  questions is less by as much: 2,840 MiB of 8 GiB where it was 2,968. What
  is kept of the gathered manifests read for them is not counted, so tables
  few and of many files may hold more than the setting ("And a most for what
  they take", below). With both settings 0 every table is kept, as before.
- **A question that makes much in one step may be refused where 1.0.2
  answered it**, before it makes it: one value of more than a fifth of the
  reader's memory as the asker's (400, `--longest-value-mib`), and more than
  some 48 MB of constants on a reader of 8 GiB, or some 24 on one with
  `--peers`, for memory (507), as `length(repeat('x', 1500000000))` is; so may
  one text or list of more than some 760 MB of a row, and `string_agg` or
  `array_agg` of more than about 1 GiB of texts on one of 8 GiB ("A step that
  is about to make more than the reader has memory for", below).
- **A server that writes the events table of siglake 0.5 is not moved as it
  is** (`--shape events`): this release neither reads nor writes one. Let the
  old release store what is in its log: stop it, and see that `--wal-dir` holds
  no segment. Then give the new one a location for a table of logs and a log of
  its own ("The events table of siglake 0.5", below).
- **An ingest server told nothing is held to less**: what it holds in memory
  to three quarters of what the process may use, less 16 MiB for each worker,
  and to half of it at the least (`--ingest-memory-mb`), and its log to half of
  what the log's disk has for it at the start, where it was half of the disk's
  size (`--max-uncommitted-mb`). With memory to spare the first costs rows: 13
  in 100 fewer a second of one table with eight workers in 16 GiB. Where other
  data shares the log's disk, the second may answer 429 sooner while commits
  cannot be made ("What an ingest server holds is counted in one place" and
  "Told nothing, a server's log is bounded", below).
- **What an ingest server's merges set aside is on the disk of its log**, and
  no longer in the system's place for temporary files, unless `--scratch-dir`
  says where. A small log's disk under many workers has no room for it, and
  merges then hold it in memory: name a `--scratch-dir` on another disk there
  ("A server with a log puts what its merges set aside on the disk of its
  log", below).

### New

- **The readers of a deployment answer a question together.** A reader
  that is told its peers asks them for parts of a question that reads a
  gibibyte or more: each reads a part of the table's rows, and the reader
  that was asked puts the parts together. Aggregates are asked so, and
  sorts that keep a few rows by anything but the table's time; the latest
  rows, rows that would all cross to one reader, aggregates that keep
  every value they are given (two distinct counts, `median`, `array_agg`),
  and questions of two tables stay the asked reader's. The answer is the
  one a reader gives alone. A reader answers parts with threads and in
  places of their own (`--parts-threads`, `--parts-at-once`), so that
  whatever its peers ask of it, its own askers have all of theirs. A part
  that a peer refuses, or that is lost before its rows were taken, is run
  by the reader that asked, and so is that of a peer of which nothing
  comes for three seconds (`--peers-silent-seconds`), which is asked for
  no other until it says that it is there; a question whose part is lost
  later, or that has no room for its parts together, is answered again by
  that reader alone, and fails only where rows of its answer were sent
  already. What a question may take holds for each part where it is
  answered, and a question reckoned at more than a tenth of a second to
  plan is asked of one reader. What those rules do not hold back is met by
  every reader that is asked, where without peers one is.

  Off unless set: a secret every reader is started with (`--peer-secret`,
  `SIGLAKE_PEER_SECRET_FILE`) and the others' addresses (`--peers`) or a
  name that answers them all (`--peers-name`, a headless Service:
  `deploy/k8s/components/peers`), with `--parts-from-mib` for the size
  from which a question is asked in parts. The secret is never sent, nor
  is a token: two readers show each other that they have the secret before
  anything of a question is said, and seal what they say then. A proof is
  good for half a minute and a request is let in once, and what requests hold
  before they are known to be a peer's is bounded before any of it is read
  (`--peer-requests-mib`, 64 unless told). Whoever has the secret may read
  every table of the readers. A reader asks only readers of its own release,
  so a deployment is upgraded with every question answered.

  A question of nearly as many groups as rows, a count of distinct long
  texts, is slower in parts than in one reader. An answer's `stats` say
  `parts`, and `planned` and `read_bytes` are then the sum of its parts;
  `/metrics` counts the questions asked in parts, their parts, those run
  in a peer's place and why, and those lost, and on the reader that
  answers them the parts among its questions. Tried with up to five
  readers on one machine, and not yet on several: no published figure is
  of a question asked in parts ("A question answered by several readers"
  in docs/running.md).

  **What is still open:**

  - Three small readers gain next to nothing by parts as they are set: a peer
    answers them with half its threads, so that its own askers lose nothing,
    and the rows are dealt evenly whatever each reader gives. As many threads
    for parts as for a reader's own askers give the time back, and cost a
    crowd of short questions most of its answers. To deal the rows by the
    threads that each reader gives is likely to be the better mend.
  - An aggregate's steps hold more than is counted to its question, in parts
    as in one reader: near twice as much in a grouping of 125 million rows
    by `trace_id`. The aggregates that keep every value they are given hold
    the most so, and ended readers: they are asked of one reader.
  - Whoever stands between two readers, or answers for the peers' name and
    reaches one of them, can still cost time, though they change no answer
    and end no reader. They can let the true pieces of a reply by slowly,
    each a little before its peer counts as silent: questions of less than a
    second took 17 to 20 so, and a long one may take until its own time is
    over. And they can begin requests in a peer's place, and hold the room
    that the peers' own need, so that the reader that asks runs the parts
    itself. On a network where others can hear what goes between the readers,
    one of two is required, and either keeps away the second: TLS to every
    reader with its certificate checked, or a network that encrypts what goes
    between the pods or the machines. A rule of who may reach a reader does
    not, since the readers answer each other on the port that everybody asks
    them on.
  - `deploy/k8s/components/peers` brings neither: the readers ask each other
    by plain http on the port they answer everybody on, which no
    NetworkPolicy tells apart. It says what one has to let in. It has not
    been applied to a cluster.

- **A reader tells which attributes a table has, and which values stand
  under one**, without a question in SQL over the rows: `POST
  /api/v1/attributes` and `POST /api/v1/attributes/values`. A menu or a
  completion of a front end was filled by a question in SQL that reads
  every row of its range (`select distinct
  unnest(map_keys(log_attributes)) from acme.logs`). These read the
  dictionaries the data files keep of each column, the files' indexes and
  the rows of a few row groups. What is asked is of a table and a range of
  time, and may be of those that begin with or contain a text, up to a
  `limit`. A key comes with what it is a key of (the record, its resource,
  its scope), the type its values were sent as and the column that holds
  it; the table's own columns that a menu lists (`service_name`,
  `span_name`, `metric_name` and eleven more) are listed and asked of as
  keys are.

  On a machine of 16 cores, asked again and again (and, in brackets, read
  for the first time). The keys in SQL are by the statement above, which
  reads one map of a table's twelve; of all twelve they took 4.6 s and
  44 s:

  | | this | in SQL |
  |---|---|---|
  | every key of a day of 100 million log records, on a local disk | 5 ms (45 ms) | 2.4 s (3.5 to 4.2 s) |
  | every key of a billion log records in an object store | 20 ms (0.6 to 1.4 s) | 10 s (10 s) |
  | the values under one key there, of the latest 16 row groups of 1,983 | 166 ms (0.3 s) | 7.6 s (7.6 s), of all |
  | the same of every row group, asked for with `row_groups` | 7.8 s (7.9 s) | 7.6 s (7.6 s) |
  | the 1,000 first of a key's very many values there, of every row group | 21 s (20 s) | 1.0 s (1.2 s) for any 1,000 |
  | the 1,000 first values of a column of the table's own there | 192 ms (0.5 s) | 23 ms (0.2 s) for any 1,000 |

  So the keys are this address's to tell, and the values under one of the
  latest row groups. A column's values over a whole table, which SQL has
  from the indexes, any thousand of a key's very many, and a list of keys
  that are themselves millions are quicker in SQL.

  A list that may lack something says so: `complete` is false, and
  `incomplete` says by what, for a program to read. Asking to have more
  looked at (`row_groups`) is a field of the same request. The keys, and
  the values of the table's own columns, are whole as a rule; the values
  under a key are those of the rows of the latest 16 row groups that hold
  it, and of more where those are small, up to a million rows or 64 MiB of
  attributes, and before those what the indexes list, which leave out a
  value that fewer than 16 rows of a row group hold. A list is of whole row
  groups, so one for a short range may hold what only a row outside of it
  has, long before it in a table of few rows: `first_time` and `last_time`
  say what time the list is from. Attributes of a span's events and links
  and of exemplars are not told. Files written by every release are asked
  ("Which attributes a table has" in docs/sql-endpoint.md).
- **An agent's tool for the same, `find_attributes`**, of `siglake mcp` and
  of a reader's `/mcp`, beside the four there were. Of a reader before
  this release it fails, and says what to ask in SQL instead.

- **Values are sent beside the SQL.** A question names them `$1`, `$2`, and
  a fourth key of the request has them in that order: `"values": ["cart",
  20]`. A program that made a question of what a person typed had to quote
  it into the SQL, and a value that was quoted wrong was SQL. A value sent
  so is never read as SQL, whatever it holds. The question is planned,
  answered by the indexes and held to every bound as the same question
  with its values written out. `POST /api/v1/explain` takes them, and
  `siglake sql` and `siglake explain` with `--value` and `--values`. Too
  few, too many, and one that cannot stand where it is named are refused
  (400) by its name ("Values beside the SQL" in docs/sql-endpoint.md). Name
  the answer's columns with `as`: one made of a value is named after it
  otherwise.
- **Digests in SQL**: `md5`, `sha224`, `sha256`, `sha384` and `sha512`, and
  `digest(text, 'blake3')`, which takes `blake2b`, `blake2s` and each of
  the others by name. Of text or of binary, a column or a constant, and of
  a `trace_id` or a `span_id` once it is cast to `bytea` ("Digests" in
  docs/sql-endpoint.md).
- **A reader tells how long a table keeps its rows**: `GET
  /api/v1/tables/acme.logs` has it as `retention_seconds`, and `siglake
  describe` says it beside a table drawn on a terminal. Until now only
  `siglake retention` told it, which needs the store the tables are in.
  The reader does not set it. The request has a question's place for as
  long as it takes, ten seconds at the most, and is counted as one.

- **A most for the tables a reader keeps**, `--tables-kept`, 4,096 unless
  told. Of the tables a reader found through the catalog, those asked about
  longest ago are let go of past that number, each when no question holds
  it; the tables it was started with are not counted and not let go of. Its
  log says when that first happens. A question about one that was let go of
  finds it in the catalog again, at the version it has by then, and pays
  what the first question about any table pays: with the table in an object
  store, 46 ms for a `count(*)` that takes 0.35 ms of a table that is held,
  72 to 77 ms for one row, and on a local disk half a millisecond. While the
  catalog cannot be asked it is read as it was when it was let go of, as a
  table that was kept is. `siglake_query_tables_kept`, `_tables_kept_limit`
  and `_tables_let_go` count them, as `/stats` does. 0: any number.
- **And a most for what they take**, `--tables-kept-mib`, one part in 32 of
  the memory the reader may use unless told, 256 MiB of 8 GiB: a table of
  many files takes more than one of few. What is counted is what a table
  holds of itself, its list of files and the directories and tallies of its
  term packs with it, and not what `--metadata-cache-mb` counts already.
  4,096 tables of 40 files count as 310 MiB and were measured to take 306.
  Past it tables are let go of as past `--tables-kept`, but never the
  sixteen asked about last. It is taken off what a reader with a catalog
  gives its questions: 2,840 MiB of 8 GiB where it was 2,968.
  `siglake_query_tables_kept_bytes` and `_tables_kept_bytes_limit` say both.
  Not counted is what the reader keeps of the files named in the gathered
  manifests it has read, some 250 bytes a file: of a table of 200 files in
  one gathered manifest, 248 bytes a file, where 161 a file were counted of
  it. So where tables are few and of many files they may hold up to about
  one and a half times the setting beyond it, some 390 MiB at 8 GiB.
  With both settings 0 every table is kept, as before.

### Changed

- **A token of some workspaces is refused a plan that reads what the reader
  does not know.** What a question reads is looked at by name and again in
  its plan. A source of rows in the plan that was neither a table of the
  reader's nor one that reads nothing of anyone's was let through; it is
  refused now (403). No question was found that has one: what SQL can name
  beside the reader's tables is `generate_series` and `range`, `VALUES`
  and a question's own parts, which are answered as before.

- **The index of a merge of many files is made in less time, and that of
  hundreds of files of rows rich in words of their own in a quarter to a
  twelfth of it: its next term comes from a heap of its sources.** A merge
  makes its file's index from its sources' indexes, term by term in their
  order, each term with its rows in every source that has it. For each
  term it looked at every source three times over: for the least term any
  of them was at, for what is long of that term and is asked of the store
  before any of it is waited for, and for the term's rows. So the index's
  part of a merge took time by its terms times its sources, and a table of
  many small files paid it most. The sources' row groups are now kept in a
  heap by the term each is at. The row groups that hold the next term hang
  together from its top, and are found there with a look at no others but
  those next below them, but for the stretches said below. Two terms are
  told apart in the heap by their first sixteen bytes and their length
  where those say it, as two words are. The attributes of one map begin
  with sixteen bytes or more of its name, so two of them are read to be
  told apart, as the walk read them; and so are two values of one column
  wherever sixteen bytes do not reach to where they differ.

  The index's part of a merge alone, which is one thread's work, by the
  clock, before and now. Of made-up rows of 64 words each that no other
  row has:

  | files | rows a file | a word | before | now | for a term, before | now |
  |---|---|---|---|---|---|---|
  | 300 | 1,000 | sixteen hex digits | 27.2 s | 5.1 s | 1.42 µs | 0.27 µs |
  | 300 | 1,000 | thirty-two | 30.1 s | 7.6 s | 1.57 µs | 0.40 µs |
  | 738 | 500 | sixteen | 84.0 s | 6.8 s | 3.55 µs | 0.29 µs |
  | 738 | 500 | thirty-two | 88.6 s | 9.9 s | 3.75 µs | 0.42 µs |

  And of logs, the files of one worker as ingest writes them, 556,000 rows
  a file of Hippodrome's records and 524,000 of the hard corpus's, in ms:

  | files | Hippodrome's, before | now | the hard corpus's, before | now |
  |---|---|---|---|---|
  | 2 | 121.5 | 122.8 | 197.8 | 198.0 |
  | 4 | 244.5 | 246.8 | 370.2 | 372.0 |
  | 8 | 517.4 | 497.3 | 738.2 | 716.7 |
  | 12 | 818.6 | 743.4 | 1,140.1 | 1,065.4 |
  | 18 | 1,306.2 | 1,114.3 | 1,761.1 | 1,571.9 |
  | 32 | 2,596.6 | 1,960.7 | 3,383.0 | 2,749.4 |

  Each figure of logs is the mean of six merges, the program before and
  the program now by turns; of the made-up rows it is one merge before and
  the mean of two now. The thread's processor time is within 1 % of the
  clock's from eight files up, as it is for the made-up rows, and up to
  3 % under it for two and four. A merge behind ingest takes ten to twelve
  commits' files, or those of fewer commits once they hold ten million
  rows, which is about eighteen of these files: its index takes 7 to 9 %
  less time for twelve of them and 11 to 15 % less for eighteen. Of such a
  merge's terms 97 to 98 % are in one file alone and under 1 % in every
  file.

  A merge of fewer than eight row groups looks at every one of them for
  every term, as it did: so few are walked in less time than a heap of them
  is kept, by 1.5 to 2.7 % for two files. A merge of a few old files into
  one of forty million rows is such a merge, and takes what it took, to
  within 1 %. And where three in four of the row groups that are not past
  their last term hold one term after another, a heap's merge looks at
  every row group for the next as well, those past their last term with
  the others, and reads each term whole, until a term comes that fewer
  hold. What is left of a merge once one row group alone has terms is
  found so too: every row group is looked at for each of those terms,
  once where the walk looked three times.

  Files of metric data points are the nearest to that of the tables
  measured: they hold the same series' attribute values, few terms with
  very many rows each. Of one worker's files of the hard metrics as ingest
  writes them, 530,000 points a file, 6 to 24 % of the terms of eight to 32
  files are in every one of them and a term is in 4.4 to 7.3 of them; of
  merged files of ten million points, 4 to 18 % and 3.1 to 4.2. A walk and a
  heap take the same time for the index's part of a merge of either, to
  within 1 % at every number of files from eight to 32: its time is its
  rows'. By what the programs say of their own merges, the index of 33
  files of nine million made-up points took 0.251 s before and 0.254 now.
  What the heap costs at the most is where every source holds every term
  and a term has a row or so in each: the index of files made up so took
  0.9 % longer than before with 8 of them and 2.0 % with 32.

  The merged index is the same byte for byte, and the store is asked for
  the same bytes in the same order: nothing of a file or of a question
  changes.

- **The newest rows in an order that is settled are found without reading
  the others.** `order by timestamp desc, span_id limit 100` read every
  row the conditions left, where `order by timestamp desc limit 100` reads
  those of a few row groups. Both now do. The newest 100 of a billion rows
  in an object store, asked again and again of a reader with 16
  processors, take 75 to 100 ms where they took 260 to 270, and about 70
  by the time alone. Three kinds of list are slower by what it takes to
  look at the newest first, as a list by the time alone is: one whose
  conditions leave some thousands of rows (24 ms for 19), one of few
  columns or of rows spread over every file, which are read as quickly
  whole (8.4 ms for 6.3, 26 for 24), and one whose conditions no row holds
  (13.5 ms for 9.8; asked first of a reader just started, about 200 ms for
  110, and 8 requests to the store more). `--no-newest-first` is the way
  back, for lists by the time alone with them.
- **`map_keys(log_attributes)` reads the keys of a map and not its
  values**, where a question takes nothing else of the map: in a join by
  an equality too, and not above a window of an aggregate, an `unnest` of
  another column or a join by no equality.

- **A page of a data file that carries a checksum is held to it**: a
  question that reads one whose bytes are others fails, where it could be
  answered from them. No writer of this program gives its files any yet, so
  nothing is compared of them and no question takes longer.

- **A column that a filter would write out long is made first and then asked**
  (`--max-filter-parts`, 1,000 parts unless told). `with`s that clean a column
  one upon another (`case when a = '' then null else a end`,
  `coalesce(nullif(a, 'x'), 'none')`, a `case` of twenty `when`s) and are then
  filtered, joined or ordered by it, or asked for its `max`, were written out
  by that filter at two to twenty times the length for each step, for every
  file anew. Ten such steps ended a reader of 8 GiB, and of a `case` of twenty
  `when`s two were all that 1.0.2 let through. 498 steps of the first are
  answered now in 0.3 s, 223 of the second in 0.1 s and 212 of the third in
  0.5 s. What it costs is that the files' own figures, and reading the other
  columns only where the first holds, are of no use to what is asked of such a
  column.
- **A question over many files is planned sooner.** 1.0.2 took some microsecond
  longer than 1.0.1 for each file in a question's range (`max(body)` over 4,096
  files 12.2 ms where it took 7.8), for what a question says of the bytes it is
  planned to read, and for what is held of its files being listed at the end of
  the one before. The bytes are said from what is found once in each file, and
  files whose footers are held are gone through many to a task. The same takes
  3.1 ms, the newest ten rows 4.6 where 1.0.2 took 14.9 and 1.0.1 10.5, and a
  count of the rows with a word 5.7 where they took 8.0 and 6.3. A question
  over few of a table's files is planned by those few and not by all of them,
  as before.
- **Steps that double are planned quickly.** Six and eight steps of `case when
  a > 1 then a + 1 else a end` over a table of two files, asked for the least,
  took 26 and 348 ms to plan in 1.0.2 and 21 and 277 in 1.0.1. They take 1.6
  and 2.0 ms.
- **A long `or`, or `and`, is planned in halves.** Twice as many terms took
  four times as long: 1,000 of `coalesce(log_attributes['k'], '') = 'x'` took
  2.2 s to plan and 1,000 of `coalesce(log_attributes['k'],
  resource_attributes['k']) = 'x'` 3.5, and 1,996 of either were refused. 1,000
  take 0.2 and 0.3 s now and 1,996 take 0.6 and 0.8 s, and 1,996 of
  `coalesce(severity_text, '') = 'x'` 0.1 where they took 4.5. Some 2,000 terms
  are the most of any, for how deep they stand and no longer for what they
  take. A list, `a in ('x', 'y')`, takes less than 0.1 s and is still the
  better way to ask.
- **The making of a plan is given up when nobody waits for it**: when the
  question's time is over, its asker has gone or it is given up for memory. It
  went on to its end before, on a thread that answers questions, and as many
  such as a reader has threads had it answer nobody. It now ends between two
  of its steps, and what takes more than about a tenth of a second to plan is
  planned beside those threads. One step is still not ended: of nine questions
  made to plan for one second to hours with every bound lifted, three were in
  one that was at work 40 s after they were given up. Others were answered
  meanwhile, in 0.14 s at the most.
- **A question that reads a large table in many places holds less**, and is
  planned sooner. What is read, a row group at a time, was in a plan three
  times as it was made, some 2 kB for each row group of each scan, and is there
  once: a `union all` of 400 `select`s over a table of 20,409 row groups takes
  6.3 GiB and 10 s to plan with every bound lifted, where it took 16.4 GiB and
  17 s. As a question ran, each took up to 7 kB more, for figures that only
  `explain analyze` shows. They are held for 256 at a time: 400 `select`s over
  a table of 4,000 row groups held 14.7 GiB and hold 3.8, in 12 s where they
  took 19 s. `explain verbose` shows a stand-in for the files of a scan of more
  than 256 until `RowGroupsNamed`.

- **A step that is about to make more than the reader has memory for is
  refused before it makes it.** Until now what a step makes in one go was
  counted, if it was, once it was there, and one question ended a reader of 8
  GiB with every other question it was answering. Three ways were named in
  1.0.2's "Not in it yet"; each ended such a reader in every run or nearly,
  and 1.0.0 and 1.0.1 as well. By default each of the three is refused now, in
  ten askings of ten, and the reader answers the next question:
  - *A function told to make much*, or that makes many times what it is given:
    `repeat`, `lpad`, `rpad`, `range`, `generate_series`, `array_repeat`,
    `array_resize`, `make_array`, `concat`, `concat_ws`, `overlay`,
    `array_concat`, `array_append`, `array_prepend`, `array_to_string`,
    `encode`, `replace`, `regexp_replace` and `translate`. How much it will be
    is reckoned from what the function is given, and of a constant from how
    often a plan was seen to hold one; of one in a branch of a `case`, for the
    rows that take that branch, unless a condition of the `case` calls one of
    these. `a || b` is reckoned so only in a question that also calls one of
    these or writes out a text of 64 KiB or more. One value of
    more than a fifth of the reader's memory is refused as the asker's (400;
    `--longest-value-mib`), and what the reader has not left at that moment is
    refused for memory (507). Of 546 questions made to take much, 320 ended a
    reader of 8 GiB of 1.0.2, each asked once and alone. Asked three times over,
    one of them ended it now, once: it is the first under "Not in it yet".
  - *Very many made columns*: `select severity_number + 0 as c0,
    severity_number + 1 as c1, ...` of 5,000 such. A step that makes much of
    each row is given fewer rows at a time, as many as it makes 32 MiB of
    (`--batch-text-mib`), and fewer on many threads. Nothing is copied for it.
  - *Texts gathered* by `string_agg` and `array_agg`, in a grouping or over a
    window: a table joined with itself by a column of one value, with the other
    side's texts gathered. What each batch adds is asked for before it is
    gathered, and with it what handing it all on will take.

  What it costs:
  - A question that makes more than some 48 MB of constants, on a reader of 8
    GiB, is refused (507), where up to 1.7 GB were answered with 6.4 GiB held:
    `length(repeat('x', 1500000000))`. A plan was seen to hold one 160 times
    over where an aggregate by a key is of it, and 5 to 12 times in a condition
    or a column, and where it stands is not known as it is made. So they may
    come to a 160th of what the reader has left of `--memory-full-mib`. On a
    reader with `--peers` it is half of that, some 24 MB of 8 GiB, for an
    aggregate of one table and for a sort of one that keeps a few rows by
    anything but its time, whether or not a peer is then asked (for two
    distinct counts, `median` or `string_agg` none is): such a question is
    planned twice there, and what each plan makes is counted. The latest rows,
    a few rows as they are found, a window, an aggregate that takes its rows in
    an order, and a question of two tables or of none are planned once, and
    have room for as much as without `--peers`. In `explain` what is past the
    first MiB of them stands as it was written.
  - Rows of which a step makes so much that it is given few of them at a time
    are made on fewer threads at once where the reader has not ten times that
    left; and a step that makes one text or list of more than some 760 MB of a
    row is refused, as in `select count(*) from (select unnest(range(0,
    200000000)))`, which was answered in 30 s with 7.4 GiB held.
  - `string_agg` and `array_agg` are refused once what they hold, and what it
    takes to hand it on, are more than the reader has. On one of 8 GiB with
    nothing else to do up to 1 GiB of texts gathered take as long as they did,
    and 1.5 GiB 0.55 to 0.8 s for 0.3 to 0.5, for the parts of the grouping wait
    for each other's room there. From about there on some are refused that were
    answered: 1.2 GiB of a table's texts in three groups 3 times of 100 (on an
    earlier build of these changes; the later ones do not touch how texts are
    gathered). Of 2 GiB more are, and all from 2.5 GiB on. 1.0.2 answered `array_agg` of 2 GiB,
    and was ended by `string_agg` of 2 GiB and by most that gathered more.
  - A question that makes a long text of each of very many rows and keeps a
    number of it, as `max(length(repeat(body, 200000)))` over every row, ended
    the reader in 2 s. It is given a few rows at a time now, holds 0.9 GiB, and
    goes on to its time limit (504, `--max-seconds`), for what it asks is
    terabytes of copying.
  - Of 36 questions over 200,000 rows, each asked 41 times of either release and
    in both orders, 29 took as long as they did to within 4 in 100, and two were
    faster by 13. The length of a `repeat` and three distinct counts took 4 to 7
    in 100 longer (0.1 to 1.1 ms), and a window by trace id 3 to 5. A text of 2
    MB that is written in the question and cut anew for each row (`left('...',
    severity_number)`) took 0.46 s for 0.26.
  - A long text written out in a branch of a `case` is counted beside every
    row, whether its branch is taken or not, and the rows are given a few at a
    time: `max(length(case when severity_number > 100 then repeat('x', 1000000)
    else body end))`, whose branch no row takes, took 0.14 s for 0.024. A call
    there, as `repeat(body, 100000)`, is reckoned for the rows that take it.
    To find them each condition before it is worked out of the rows in hand,
    and again as the rows are made: some three times over. With
    `regexp_count(body, '[aeiou][^aeiou]+[aeiou]') > 0` as the condition of
    `repeat(body, 100)`, over 40,000 texts of 14.5 KB, the question took 2.4 s,
    where with the call reckoned for every row it took 1.2; 1.0.2 was ended by
    it.
  - `replace` of one letter by more than one looks once more at each byte of
    the texts: `count(*)` of rows `where replace(body, 'a', 'bb') like '%bbc%'`
    over 40,000 texts of 14.5 KB took 0.98 s for 0.90. Where what is put in is
    no longer than what it is put for, and of `regexp_replace` where it is no
    longer than the least the pattern finds, nothing is looked at; other forms
    of either are looked at row by row.

  How much room is asked for the copies of a long text, ten times what a step
  makes of its rows and 160 times a constant, was set in a second try. What it
  was to hold was written down before either: none of 17 questions of long texts
  to end a reader of 8 GiB in ten askings each, neither of two in thirty, and
  none of the 546 in three. With 3 and 12 times, four of the 17 ended it, two of
  them every time. With 10 and 160 none of the 17 did in 170 askings; one of the
  two did in 2 of 30, and the same one once among the 546, which misses the
  mark and is named below. Of 27 more questions, written after the numbers were
  set, 18 ended 1.0.2 both times they were asked, and one ended this once in 135
  askings.

  A refusal says what "was to make" how many MiB, and
  `siglake_query_memory_steps_refused` at `/metrics` counts them. `0` for
  `--memory-full-mib` turns all of it off but for the longest value.

- **Counts of different values, groupings by a column of tens of millions of
  them, and windows over as many partitions no longer end a reader.** Asked
  alone, the first of these ended one of 8 GiB in 28 of 30 runs and the others
  in every one. 1.0.2 has them all. 1.0.1 has the first two, and was not asked
  the others:
  - `select severity_text, count(distinct body), count(distinct trace_id) from
    logs where ... group by 1` over 31 of 125 million rows is answered now in 57
    of 60 askings, in 3 s with 7 GiB held, and refused (507) in the others. Over
    44 million and more it is refused.
  - `select count(distinct trace_id), count(distinct span_id) from logs` over
    all 125 million is answered, in 6.4 s with 5 GiB held.
  - `select count(distinct span_id) from logs` over as many, all different, is
    refused; it is answered over 112 million, as it was.
  - `count(*) over (partition by span_id)` over 24 million is refused; it is
    answered over 19 million, as it was.

  What a grouping hands on from one of its steps to the next, the table it finds
  its groups by, and the rows a window keeps are asked for now before they are
  made, and the parts of one grouping take turns where there is not room for all
  of them at once. Different ids and texts are held in a set of our own, of 31
  to 62 bytes for an id of 16, where it was some 150. `array_agg(distinct ...)`
  of two columns over 25 million rows, answered in two of three runs before with
  7.5 GiB held, is refused. Two distinct counts of 200,000 texts, all different
  and with no group, take 4 to 5 in 100 longer (1.4 ms), and of ids 12 to 15 in
  100 less.

- **A question refused for the memory that others hold can wait for it**, where
  the reader is told how many may (`--memory-waiting`; 0, and so none, unless
  given). It gives back what it has, holds nothing while it waits, and is begun
  again in its turn, for `--memory-wait-ms` at the most (10 seconds). Together
  with `--memory-high-mib` at the value of `--memory-full-mib` it had a reader
  of 8 GiB on 16 threads give 1.6 to 98 times the heavy answers it gave under
  five of six loads, none of the sixth as before, and 1.6 to 8 times the short
  ones beside them. It is no default: on 4 GiB and 8 threads more than 1 of 100
  short questions were refused with it in four of the six, which was the bound.
  It is to be tried, and not recommended: a question that is begun again and
  refused a second time waits until `--memory-wait-ms` is over and is then
  refused, even when nothing else holds memory. These figures were measured with
  that fault in, and it is not known whether they change once it is mended.
  "What a reader holds" in docs/running.md has every figure, for which readers
  the two are to be tried, and what they cost.
- **A server with a log puts what its merges set aside on the disk of its
  log.** A merge puts parts of an index by on a scratch disk
  (`--scratch-dir`), and in every release until now a server not told where
  put them in the system's place for temporary files. Where that is held in
  memory, as `/tmp` is on many systems and in many containers, it is memory
  the container is charged for, and the server counted none of it: one of four
  workers in 3 GiB, sent long stack traces as fast as it took them (two tables
  of logs and one of traces), was ended after 64.5 s. Now `siglake ingest`
  with a log puts them in `merge-scratch` in the log's directory (`--wal-dir`)
  unless told otherwise. The same load went on for its three minutes twice, at
  2,304 and 2,337 MiB, and so did three tables of logs, traces and metrics of
  mixed kinds, at 2,308 MiB both times. What a merge puts by there is counted
  as memory all the same, as where it is held in memory. Folds put by there
  too: up to 8 GiB, or half of that disk where that is less
  (`--merge-fold-room-mib`). What merges and folds put by on the log's disk
  leaves the log the room it may still come to, and for its segments in no
  batch yet what the server holds of requests before they wait (the MiB it
  says for `--max-segments`) or a sixteenth of what the disk had for the log
  at the start, whichever is more, and what the workers' open batches may hold
  (`--batch-mb` for each): a log that cannot be written ends the server. A
  merge that would need more there holds it in memory, counted in the new
  `siglake_merges_put_by_in_memory`, and a fold takes three quarters of what
  is left at the most, or waits. The room is less by all the log may still
  come to, so it is merges of large indexes that are held in memory, and long
  before the log is full: on a log's disk of 16 GiB the first was after about
  a minute, when some 1,100 MiB of the log's 7,559 were behind rows not yet
  committed. Those take the process past its target: in 4 GiB, its log on a
  disk of 4 GiB, the load below held 3,683 to 3,837 MiB for a target of 2,944,
  three times of three, and every row was there once. On a log's disk of 16
  GiB, five tables sent rows of 2,400 bytes as fast as they were taken, their
  late rows folded, and one table's commits refused for 300 s: the log came to
  its bound, the disk to 8,243 MiB used at the most of the 15,120 it had, 22
  merges held in memory what they would have put by, the process 12,387 MiB at
  the most for a target of 12,160, and every row was there once. A
  `--max-uncommitted-mb` at or past what that disk has free leaves them no
  room there at all; what it is told nothing is in the next entry. A small
  disk under many workers leaves them none either: what is kept for the
  batches is the most they may hold, `--batch-mb` for each worker (told
  nothing, 512 MiB, or a seventh of the memory for each worker where that is
  less). With the defaults merges and folds have no room where the log's disk
  had no more for it at the start than twice the batches and the requests
  together: for sixteen workers in 48 GiB 7,008 and 1,536 MiB, so 17,088 MiB;
  and with three processors or more, of 3.5 GiB of memory or more each, 1,216
  MiB for each processor. Every merge that puts parts by then holds them in
  memory, and every fold waits, for as long as the server runs, unless other
  data makes way on that disk. With those sixteen workers and the log on an
  empty disk of 16 GiB, the same five tables, one table's commits refused for
  60 s, had 41 merges of 41 held in memory, the process 33,452 MiB at the most
  for a target of 36,608; with nothing kept for the batches and half of the
  disk's size for the log it was 4 of 35, and 30,726 MiB; every row was there
  once both times. On the disk of 4 GiB above the batches of eight workers are
  584 MiB, and 20 merges were held in memory each time, where with nothing
  kept for them it was 4 (one run). What gives merges and folds room is
  `--scratch-dir` on another disk, or a log's disk with room to spare.
  **Open:** the log behind open batches is not counted, so the most it could
  be is kept in its place. The compactor, and a server without a log, put them
  where they did; `--scratch-dir none` holds them in memory.
- **Told nothing, a server's log is bounded by half of what its disk has for
  it at the start, not by half of the disk's size.** In 1.0.2 and before,
  `--max-uncommitted-mb` told nothing was half of the size of the log's disk,
  whatever else was on it. Where other data fills that disk past half, that is
  more than is free: while commits were refused the log could fill the disk
  before any request was answered 429, and a log that cannot be written ends
  the server. On a disk of 16 GiB filled to 74% by other data (4,148 MiB free,
  the bound 7,977 MiB), three tables sent rows as fast as they were taken and
  one table's commits were refused: the log filled the disk 20 s into the
  refusal and the server ended. Now the bound told nothing is half of what is
  free on the log's disk when the server starts and of what the log's
  directory holds already (but for what merges put by in it), and the line at
  the start says the three figures ("may have 2074 MiB of the log behind them:
  half of the 4148 MiB its disk has for it, 4148 free and 0 of the log's
  own"). On the same disk and load the log came to that bound and requests
  were answered 429, at least 1,372 MiB of the disk stayed free, the server
  lived and every row was there once. What merges and folds leave the log on
  its disk keeps a sixteenth of that same figure, not of the size: on a disk
  of 256 GiB filled to 74% by other data, the load of five tables above held 2
  merges in memory where half of the size held 94, the first after about six
  minutes with some 11 GiB of the log behind rows not yet committed, and a
  thousand million rows of a hard log corpus none where half of the size held
  45; every row was there each time. On the 16 GiB disk 23 merges were held in
  memory. This changes the bound of a server whose log shares its disk with
  other data; on a disk of its own it is a little less than it was, by what
  the file system keeps for itself (7,559 MiB on a disk of 16 GiB, where half
  of the size is 7,977). **So while commits cannot be made a server that is
  told nothing may answer 429 sooner than 1.0.2 did.** That release took rows
  until half of the disk's size was behind rows not yet committed, where the
  disk had as much free: on a disk of 1,000 GB with 550 free at the start and
  nothing in the log, 500 GB, and now it is 275. To go on for longer through
  an outage, tell `--max-uncommitted-mb` more, but less than the log's disk
  will have free; merges and folds have that much less room beside the log.
  The figure is taken at the start and does not follow what other data does
  afterwards: where that may grow, give the log a disk of its own, or tell
  `--max-uncommitted-mb` under half of what will be free. Neither by itself
  keeps merges from holding in memory what they would have put by: that takes
  a `--scratch-dir` on another disk, or a log's disk with room to spare (the
  entry before). A bound that is told stays as told.
- **A server that is told to stop says what it waits for, and begins no
  merge.** A stop waits for the merge a table has under way, which takes
  seconds and for rows whose words are mostly their own minutes, and in
  every release until now nothing in the log said so: a server that was
  told to stop and did not was taken for one that hangs. The table's
  committer also planned once more after its last commit, so a stop could
  begin the merge it then waited for. Now none is begun from the moment the
  server is told; what it would have taken is planned again when the table is
  next open. A stop that takes more than two seconds says what it waits for,
  then and every ten seconds, a table that waits for its merges says so by
  name and when they have ended, and the log ends with how long the stop
  took ("Stopping and starting again" in docs/running.md).

### Fixed

- An answer of rows without columns (`select from logs limit 3`) that was
  asked for as an Arrow stream failed at its first rows, so that what was
  sent ended short. It is whole. As a Parquet file it is refused as before,
  in words that say why.

- **A reader that is asked about many workspaces stays as quick.** Every
  question read the counters of every table its reader knew, as it began and
  as it ended, and a reader knew every table it was ever asked about. A
  question now counts what it does on the tables it reads and on no other,
  and tables asked about long ago are let go of (`--tables-kept`, above).
  One asker, each workspace's three tables asked about once, on 16 cores:

  | workspaces asked about | `select 1` | one row of a small table | memory held |
  |---|---|---|---|
  | 1 | 0.14 ms | 0.34 ms | 82 MiB |
  | 16,380, before | 851 ms | 987 ms | 4.0 GiB, 14.5 GiB at the most |
  | 16,380 | 0.16 ms | 0.40 ms | 407 MiB |
  | 16,380, all of them kept | 0.15 ms | 0.37 ms | 3.1 GiB |

  A table held is some 81 KiB with three rows in it, so 4,096 of them are
  some 325 MiB. The memory of the tables a question reads is still its own
  matter: a list of a million files is held whole for as long as its table
  is. 1.0.0, 1.0.1 and 1.0.2 have the fault.
- **`--dictionary-cache-mb` is of all tables together, as it says.** Each
  table a reader read kept that much for itself (256 MiB unless told), so a
  reader of many could hold many times what it was told, and counted it once
  in what it leaves for questions. So in every release that reads more than
  one table. What is counted of a block is now what it takes in memory, with
  what it is known by, and not its bytes alone: of the small blocks of small
  files a reader held twice what it was told. And the blocks of a table that
  is let go of go with it.
- **The first question about a table found through the catalog waits for no
  connection of its own.** The tables of a bucket share a client of the
  store: a first `count(*)` took 46 to 47 ms where it took 54 to 55, and the
  first row of a table 92 ms where it took 101.
- **Upkeep deletes nothing by a list of files that has no sum, and nothing
  that the store does not bear out.** Beside a version of a table lies the
  list of its files, and beside each gathered manifest the list of what it
  names. Up to 1.0.2 such a list was stored without a sum of what it says.
  **One changed bit in one can name another file, and upkeep of 1.0.0, 1.0.1
  and 1.0.2 then deletes the file that is no longer named, the only copy of
  its rows; the next commit writes the mistake on into the table's next
  list.** Not every bit does it, and an object store keeps sums of its own,
  which a disk may not. What a reader made of such a list was seen too: a
  file's smallest time was another, the file was passed over, and a count
  over an hour came short with 200 and no word.
  - The lists now end with a sum, four bytes, which every release of this
    program compares. A list that fails its sum is as one that is not there,
    and the manifests are read. It is said in the log and counted
    (`siglake_query_file_lists_passed_over` of a reader,
    `siglake_file_lists_passed_over` of a server or a compactor), and so is
    a list that does not count the rows it says, where it failed the
    question (500).
  - A list without a sum is not taken at its word where files are deleted or
    the next list is written: upkeep, a writer and a merge read the table's
    manifests as well, once, and write the list again with a sum. A
    manifest has no sum either, so where the two do not say the same the
    files they differ in are looked at in the store, their sizes and their
    own footers, and the one that is right is gone by. Where that does not
    tell, the list is gone by as before, none is written with a sum, no
    manifest is gathered with others, and nothing is deleted for want of a
    name that the manifest says. A reader still goes by a list without a sum.
  - Before upkeep deletes anything of a table it holds the versions it goes
    by against a listing of the store: every data file, index and manifest
    that one names is there, at its size, and named once. Where that is not
    so, or a name leads outside the table's own place, the table is damaged:
    upkeep deletes nothing of it and ends with the name, at every look until
    it is seen to, and such a name is gathered into no new list. So a
    changed bit of a manifest, of the list of them or of a version's
    metadata, none of which has a sum, costs no data file either.
  - Settled commits are listed again in fewer manifests by what their own
    manifests say. One that says other files of itself than the table's list
    does, or other sizes, rows or times of them, is damaged: up to 1.0.2 its
    word went into the table's next list, and upkeep deleted the file that
    was no longer named; or the count of rows did not come out, and no
    commit of the table was gathered from then on. It is now left out and
    the others are gathered. The log names it and what it says, and it is
    counted with the lists passed over. Questions go by the list as before.
    What to do is under "A damaged manifest" in docs/running.md.
  - **What to do**: move what runs a table's upkeep to this release first,
    the compactor or the server that keeps it. The lists are then written
    again at its first look, ten minutes after its start unless told
    otherwise. For a table that no program keeps, run `siglake file-list` or
    `siglake upkeep` on it once. Until then nothing deletes by its lists but
    an upkeep of an earlier release. Writers and readers may be moved in any
    order ([Moving to 1.0.3](docs/running.md#moving-to-103)).
- **A table whose newest metadata file is lost is not gone on from as if its
  last commit had not been.** Of a table without a catalog, a server, a merge
  and upkeep took the version before for the newest, though the table's hint
  and its newest list named a later one: the next commit took the lost
  version's name, its rows were out of the table with no word, and upkeep
  deleted their files a day later. All of them now refuse the table and say
  which file is missing. Rows that a running server has taken stay in its
  log until the file is back. Where it is lost for good, `siglake file-list
  --go-on-from <version>` goes on from the version it is told, with the table's
  `--shape` and `--partition` where the words name them. A table in a catalog
  never had the fault. So in every release.
- **A merge no longer makes a file whose index says it holds no column.** What
  an index holds is said at its file's end, in words no checksum is of. With
  one bit of them changed in one of the files a merge takes, the merge ended
  well, and the file it made was good for no question that goes by a column:
  each was refused over the whole table from then on. Of the bits of those
  words 886 in one small file did that, in 1.0.1 and 1.0.2 alike. The merge
  is now refused before it writes anything, by the damaged index's name. A
  server and a compactor go on with their other merges and try that one again
  at longer and longer waits (`siglake_merge_failures`); the files stay as
  they are, and a question the damaged one can answer is answered. Whatever
  else a merge finds wrong with an index is said with its name too, where
  only `siglake pack` did.
- **A stored file is not believed about how much it holds.** Room was made
  by the lengths and counts a file gives, before what follows was held to a
  checksum, and by some that have none. Ten bytes in the place of a term
  pack's tally asked for 3 GB, and one that said it had more sets than its
  bytes can name for 512 GiB. The last bytes of a pack say where its
  directory is: a changed bit there could have the whole pack read, or end
  the question that asked for it in a panic (500; the reader went on, and
  answered what needs no pack). A count is now held to the bytes that are
  there, a length to what they can unpack to, and a place to where such a
  thing lies, in a word index, the keys of a file, a term pack and its
  tally, a list of files, and the header of a page of long texts. What does
  not fit is refused as damaged, an index and a pack by the file's name.
  Nothing that a release of this program wrote is. A tally whose sets would
  take more than 128 MiB is made of fewer words, which takes a
  `--tally-bytes` many times what a pack comes with. A question that a
  damaged pack would answer is refused until the pack is made again
  (`siglake pack`) or taken away (`siglake pack --remove`), as before.
- **A question that fails by a damaged file says which.** A page that could
  not be read was told as "Data corruption detected" or "Page CRC checksum
  mismatch", and an index whose footer was not whole as "blob offset", with
  no word of which of the table's files it was in. The answer (500) now
  names it, and so does the reader's log, where nothing was said of a
  question that failed: what failed one by no fault of its own is there in
  the words its asker was told, once a minute at the most for the same
  words.
- **A zero in an attribute that is a double is found whichever sign it is
  asked for with.** `0.0 = -0.0` is true, and an index lists the two apart:
  where it answered (a resource's and a scope's attributes unless told
  otherwise, every attribute of a data point, and a row's own with
  `attributes` in `--index`), `['ratio'] = 0.0`, `= -0.0`, `= 0`, `in (0.0,
  1.5)` and `between 0.0 and 0.0` found only the rows whose zero was written
  with the sign asked for, with no word that others were left out. Both are
  asked of the index now, which still answers by itself. Tables need not be
  written again. 1.0.1 and 1.0.2 have the fault. Yash Verma found the fault and
  sent its first mend.
- **A question at fault is told so where it was told that the reader had
  failed** (400 in the place of 500): `between` whose sides cannot be
  compared, a stride of `array_slice` past what it takes, `nth_value(x, 0)`,
  `min` and `max` of a map, a query in the place of a value in a row of
  `values`, an answer in JSON with a map whose keys are no text, which is
  given as before as an Arrow stream, CSV or Parquet, and times of a zone
  that does not exist, as `from_unixtime(n, 'Europe/Pariss')` makes them,
  in JSON or CSV. The words name the fault and mostly what to write instead.
- **Questions that are in order are answered** where they were told that the
  reader had failed: `map_entries` of a table's column of attributes; `lpad`
  and `rpad` by a length below nothing, which is no text at all;
  `levenshtein` of two texts of which one is `LargeUtf8`; and
  `cast(cast(n as JSON) as bigint)` where rows are grouped or counted.
  `cast(x as JSON)` is text, and an Arrow stream no longer says that it is
  JSON.
- **`lpad` and `rpad` no longer end the reader by a length of a column that
  is past all measure.** `select count(lpad(body, severity_number *
  1000000000000000, body)) from logs` ended it, over three rows as over a
  million, since the room of all rows was asked for before any was looked at.
  A length past 2,147,483,647 is the question's fault (400), before room is
  asked for. Rows that come to more than 2 GiB together are taken a few at a
  time and answered, as in `select count(lpad('x', 1000000 + value)) from
  range(0, 5000)`; made in a `where`, a `having` or an `order by` they are not
  taken so, and are refused for memory (507), before room is asked for. It is
  bytes that are counted, whatever characters the text is padded with. Of a
  text or a filling that is null, nothing is made and no length refused. So in
  every release. Rows that come to less ask for what they make before they make
  it, as the other calls that make much do ("A step that is about to make more
  than the reader has memory for", above).

- **`select severity_number / 4 as k, count(*) as n from logs where
  severity_number / 4 = 4 group by 1` is answered.** Where rows were filtered
  by an expression being equal to a value that stands in it, and then grouped
  or sorted by the same, the question was refused with 400
  (`SanityCheckPlan`), in every release.
- **Rows sorted by what a condition holds equal to a value are not refused.**
  `select coalesce(log_attributes['a'], log_attributes['b']) as k,
  timestamp_ns as n from logs where ... and coalesce(log_attributes['a'],
  log_attributes['b']) = 'x' order by k, n` could be refused with 400
  (`SanityCheckPlan`), by what else its `where` asked, and was in every
  release. So was a `group by` of two expressions that are each held equal to
  a value, where the value of one stands in the other
  (`severity_number % 7 = 5 and severity_number % 5 = 2`).
- **A union of a table's column and one that a `coalesce` of an attribute
  makes is grouped and made distinct.** `select x, count(*) as n from (select
  service_name as x from logs union all select coalesce(log_attributes['k'],
  'none') from logs) group by x` was refused with 500 in every release, for a
  note that the one's column carries beside its type and the other's does not.

- **A text laid out beside many rows no longer fails a question with 500.** A
  constant of 100 MB beside 30 rows, as in `string_agg(repeat('x', 100000000),
  '')`, or a text of 200 MB made of each of 20, came to more than the 2 GiB that
  one column of a batch holds, and the question failed as by a fault of the
  reader's. Such rows are taken a few at a time now, and the question is
  answered. Where that cannot be, it is refused for memory (507): a list of 3 GB
  in one row, or a text that long made of each row in a `where`. 1.0.2 has it.
- **With `--spare-threads` an ordinary question is no longer forgotten until its
  time is over.** A thread that was told to be spare went to sleep with what had
  given way on it, and nothing else woke that. With 64 spare threads on a full
  machine 23 of 81 questions waited so, and now none of 262. 1.0.2 has it. What
  1.0.2 does not have: a thread that was let in may now stay so after the long
  turns have ended. `siglake_query_spare_threads_let_in` does not go back to 0
  then, and fewer threads sleep than were asked for. No question was lost or
  answered wrongly in the runs that showed it. The setting stays off unless it
  is given, and a reader without it has none of this.
- **A table whose files the store refuses no longer holds up the server's
  other tables.** Files that a store refuses are tried until it takes them.
  In every release until now they kept the places of the uploads, the
  table's workers waited behind them with rows in hand, its requests filled
  the memory for requests, and the clock that closes a thread's log segments
  waited for its full queue. Two tables sent 40,000 records a second each
  beside one that was sent as many as the server took came to 4,800 a second
  each within a minute of the third's files being refused. Where a store pushed
  back for one table's prefix alone (503), its uploads also had the turns the
  bucket's uploads take then, for as long as each try goes on, and the others
  had no file stored for half a minute at a time.
  Now a table of which the store has taken nothing for five seconds is told
  apart: its requests are answered 429 once files of a quarter of
  `--max-uploads-mb` wait for the store (`--refused-uploads-mb`; 0 never to),
  its uploads have turns of their own, and no table's log segments wait for
  another's. From the first file of it that the store refuses, its workers
  leave the last quarter of that room to the others. When the store takes
  files again, all that was taken is committed, once ("When the store fails"
  in docs/running.md). New in `/metrics`: `siglake_tables_refused_by_store`
  and `siglake_refused_store`. **Open:** several tables refused at once still
  take some of the others' pace. With ten tables of twelve refused for 90 s,
  four workers in 8 GiB, the other two, sent 40,000 records a second each,
  were answered 36,324 and 36,368 a second, never more than 5 s without new
  rows; with five of seven, refused for 60 s, 37,949 and 38,082. A larger
  room holds it, for memory: with `--max-uploads-mb 3072`, ten of twelve
  refused, the two were answered 39,787 a second each, and the server held
  7,538 MiB at the most, for 6,752 by default; five of seven, 39,877 each,
  and 7,599 MiB for 6,306. And one
  refused table sent rows that do not compress may still stall the others:
  with eight workers in 8 GiB, once in four runs, the other two had no new
  row for 50 s; told `--ingest-memory-mb 4096`, half of the memory, they went
  on at their pace twice of two.
- **What an ingest server holds is counted in one place, and its batches end
  sooner where that is as much as it may hold.** In every release until now the
  requests that wait, each table's batches, the files on their way to the store
  and the merges were each held to a number of its own, and nothing held them
  together. In a container of 3 GiB a server of one worker was ended by the
  kernel 2 s after logs, traces and metrics were sent to it at full pace
  together, and after 49 s of one busy table with twenty quiet ones beside it.
  Now `--ingest-memory-mb` counts them together: three quarters of the memory
  the process may use, less 16 MiB for each worker, unless told, and 0 for no
  such bound. Where they come to more, a batch ends sooner, one waits for
  another to be written, no more workers join for a table that has one, no file
  is kept in memory for its merge, and a merge waits for up to ten seconds
  for room, and then goes ahead: the number is a target, which the batches
  give way to, and not a bound on the process. Told 2,288 MiB in 8 GiB, a
  server of one worker sent rows of letters held 3.3 to 4.3 GiB of its own.
  The allocator's own is counted with it, and given back while memory is
  short; so is what merges put by where `--scratch-dir` is in memory, as `/tmp` is on
  many systems, which a container is charged for and nothing counted. Both
  loads go on for as long as they are sent (two minutes here), with one, two,
  four and sixteen workers in the 3 GiB, and every row is there once ("An
  ingest server in a small container" in docs/running.md). **Open:** loads
  that a server in 3 GiB is still ended by at the default: rows of 900 letters
  at random, which do not compress, with one, two, four and sixteen workers,
  within a second; text of base64 with two workers, once of two; and 200
  tables sent a request a second each, as 1.0.2 is, also in 6 GiB. And the
  log such a load leaves may end the server again at each start, as it ends
  1.0.2: what a start reads back is in no count. Of three such logs, of
  twelve and of 200 tables, two ended a server started on them in the same
  3 GiB, after 0.49 and 1.24 s, and the third came up, once, 36 MiB under
  its limit; in 4 GiB each came up, every row there once after 10.1 to
  10.9 s, at 3,424 to 3,559 MiB ("What a start holds" in docs/running.md).
  `--ingest-memory-mb 1536` (half of the memory) holds all but the last with
  one, two and four workers, and 1024 (a third) the letters with sixteen, at
  some cost to ordinary rows: 115,919, 153,274 and 152,874 rows a second of
  logs, traces and metrics with two workers, for 153,893, 264,211 and 273,486,
  and 172,079 of one busy table, for 188,010. Very many tables are spread over
  servers (`--max-tables`): 60 went on in 3 GiB, 100 did not. And the bound
  costs where there is memory to spare: eight workers in 16 GiB took one
  table at 1,166,051 to 1,183,095 rows a second, where 1.0.2 took 1,346,816
  to 1,367,381 (13 in 100 less); told `--ingest-memory-mb 0`, 1,347,296.
  And 0 gives up the bound for all: each part of ingest is held only to its
  own, as in 1.0.2, and in 3 GiB two workers told 0 were ended after 3.3 s
  by logs, traces and metrics sent together, and after 95.5 s by one busy
  table beside twenty quiet ones (1.0.2 after 1.0 and 47.5 s). New in
  `/metrics`:
  `siglake_memory_short`, `siglake_batches_held_bytes`,
  `siglake_batches_cut_by_memory`, `siglake_batches_waiting`,
  `siglake_batches_waited_ns`, `siglake_merge_need_bytes` and
  `siglake_memory_given_back`.
- **A merge, and a fold of late rows, says once what its sources say once.**
  1.0.2 ends a row group of a batch's file where the different values of a
  resource's or a scope's attributes fill a dictionary, and so says a long
  value of each of many pods once in it. A merge put such row groups together
  again until they were as many rows as a row group may be, and what came
  after the first 8 MiB was written in every row, in this and every release
  before: a million rows of 10,000 pods with 8,000 bytes each were 39.4 bytes
  of file a row as they were taken and 88.8 once merged. Now a merge ends a
  row group where the next of its sources' would have it keep more than that,
  so a merged file has no more row groups than its sources had, and a fold
  writes its files as a batch's are ("A request that is more than one file" in
  docs/running.md). What reads many rows of such a file takes 0.4 to 0.7 of
  the time, or as much; a busy reader asked for one pod's latest rows answers
  2,033 questions a second for 3,224, since there are more row groups to look
  in. A merge makes no file of more than 1,024 small row groups, and names one
  of 512 or more full so that no merge takes it again, counting a row group
  put together of several that it may end early as one more for each time
  twice the strings its sources keep once come to what a row group keeps, and
  no more than it is made of: sources that all say the same long strings make
  one row group, and are counted as a few while the strings they share are
  few. Where they share much the count is too high, and a file is named full
  sooner than it need be: 600 sources that each kept the same 4 MB of strings,
  as the batches of a steady fleet may, were counted as 578 row groups at the
  most, made 12, and their file was named full and is merged no further. No
  row is lost; such a table is left with more files, which a reader opens
  each, than merges would make of it. 30 million rows of 50,000 pods with
  16,000 bytes each, merged until nothing more was taken (`siglake merge
  --target-rows 40000000`), were three files of 741, 956 and 235 small row
  groups, and of 722, 973 and 56 again, the first two of each named full;
  1.0.2 made one file of 112 and of 111 row groups, 130.7 and 125.5 bytes a
  row for 31.7 and 30.1. A reader asked by sixteen at once counts one pod's
  rows in such files 733 and 830 times a second, for 1,906 and 2,175 of
  1.0.2's file, and answers every column of the latest 100 rows 593 and 405
  times a second for 1 and 2. A file merged by an earlier release stays as it
  is.
- **A name that a request says once is held once until it is in the file.** In
  the tables of logs, traces and metrics a batch kept a resource's and a
  scope's attributes once, and copied into every row the service's name, the
  scope's name and version, the addresses of their schemas and a metric's
  description and unit: a scope's name of 126 KiB over 1,048,576 log records,
  two megabytes sent, was 501 files of one commit and 50 s of a worker. These
  are kept once now, as the attributes are (`--repeated-maps`, on by default),
  and a row group ends where their different values fill a dictionary as it
  does for those. That request is one file now, after 5 s of a processor, and
  the server holds 0.4 GiB for 0.9; ordinary ones cost what they did, and read
  as they did. A metric's name is still written in every row. **Open:** where
  the rows of such a request have no time of their own, so that each has the
  time the server took it at, all of them are the latest, and the question a
  view of logs opens with, every column of the latest 100 rows, reads the one
  row group they are on one thread: 16.07 s, for 0.04 s of the 502 files
  1.0.2 made of them. 1.0.2 takes as long (16.28 s) where the 126 KiB are an
  attribute of the resource, and so does this release (15.93 s). A reader's
  `--max-seconds` bounds it: told 4, it answered 504 after 4.06 s. Rows with
  a time each take 0.07 s.

### Removed

- **The events table of siglake 0.5** (`--shape events`), which 1.0.0, 1.0.1
  and 1.0.2 could write and 1.0.2 said was deprecated: one table of logs with no
  column of its own for a field. No reader of 1.0 has answered a question about
  one; other programs that read Iceberg tables do, and go on to. A server, a
  merge, a compactor, upkeep or a reader that is told to open one says that it
  is an events table and that this release neither reads nor writes one, and
  changes nothing of it or of its log. **If a server of yours writes one, then
  before you upgrade it** let the old release store what is in its log: stop
  it, and see that `--wal-dir` holds no segment. Then give the new one a
  location for a table of logs and a log of its own. The rows that are there
  stay in the old table, which nothing copies into the new one: read them with
  another Iceberg reader, and keep the programs of 1.0.2 where its files are
  still to be merged or dropped. It kept a few things that a table of logs does
  not: how many attributes a sender says it dropped, a trace or span id of a
  wrong length, whether a value was bytes or was there at all (a table of logs
  has it as text), and where a record's time was taken from ("A request that is
  more than one file" in docs/running.md).

### Not in it yet

- **A checksum of what a data file holds.** Parquet has a place for one in
  the header of each page, and this program's writers leave it empty. A
  changed bit in the store is mostly refused, as text that does not unpack,
  but it can be another text or number, answered with 200 and no word: with
  one bit of a page changed at a time, one time in four that anything was
  noticed or changed. The same bit in a file's footer, which says the
  smallest and largest value of a group of rows, was seen to change an
  answer once in 2,500. An object store keeps sums of its own and gives back
  what was put there; a disk may not. So in every release.
- **A lost newest version whose hint had fallen behind.** Two writers at once
  can leave the hint a version or two short, and then only the name of the
  lost version's list says that there was one. Upkeep looks at that too and
  refuses the table; a server, and a reader without a catalog, go on from
  the version before.
- **A sum of what a manifest and a version's metadata say.** A changed bit of
  one deletes nothing any more (above), but it can still leave rows out of an
  answer, or have the next commit begin from what it says, with no word.

- **A bound on what plans hold.** A plan holds some 1 kB for each row group of
  each scan in it, and what several hold together is not counted. The mark of
  the reader's memory refuses what is too much (507): 200 `select`s in one
  question over a table of 20,409 row groups, by a reader of 8 GiB.
- **The scans of one question do not share what they know of a table**: each
  names every row group for itself.
- **An end to one step of planning.** One that has no end keeps a processor
  and what it holds until the reader ends. None is known that is let through
  at 3.
- What is long to plan and not counted so: a `distinct` of 16,000 columns takes
  6 s, and 8,000 aggregates with a filter each 3.4 s. A long expression that is
  all a `select` asks for may take a third more than the setting says: a text
  put together of 992 attributes takes 3.9 s at 3.
- **The quickest questions as quick as in 1.0.1.** 1.0.2's list had planning as
  quick as 1.0.1's as planned for this release, which mended it for questions
  over many files and for steps that double (under "Changed"). The quickest
  questions still take longer than in 1.0.1: seven counts that are answered in
  about a millisecond from what the reader holds took 1.00 ms in 1.0.1, 1.12 in
  1.0.2 and 1.14 in this release's candidate (the published programs asked in
  turn on one machine over one table of the hard corpus's billion rows, fully
  cached, in three rounds). The candidate took 0.02, 0.02 and 0.05 ms more than
  1.0.2 in the three rounds, and the rounds of 1.0.2 lie 0.05 apart: that does
  not settle whether it is slower than 1.0.2. Of the longer questions of the
  same run some take longer than in 1.0.1 since 1.0.2, and some less.

- **A bound on all that questions take.** What can still end a reader is in
  "What a question may take" in docs/sql-endpoint.md. Of what 1.0.2's list has
  under this head, the first two entries are refused now but for these, which
  1.0.2 has as well (the releases before it were not asked them):
  - A grouping, a `union` or a distinct count by a long text that is made of
    each row, as `count(distinct repeat(body || 'x', 100000))`: asked alone it
    ended a reader of 8 GiB in 4 of 88 runs, and 1.0.2 in 23 of 31. Every thread
    has a batch in hand when the question is refused, and ends that first.
  - Steps that do not say what they are about to make: a sort, a join, `unnest`,
    and `array_agg(distinct ...)` over a window. No question of these was found
    that ends a reader of 8 GiB asked alone.
  - Many questions at once that each take much as they begin. 24 askers of
    `count(distinct body)` over 37 GB of texts ended a reader of 8 GiB in 10 of
    41 runs of 45 s, and two such askers, with fifteen light ones beside, in 1
    of 10 runs of a minute, where 1.0.2 was ended in 3 of 6; and 48 askers of
    the different ones of 600 values of 3 MB in 3 of 35, where 1.0.2 was ended
    by those in 5 of 5. Four askers of a table of 128,000 rows joined with
    itself eight times ended one in 3 of 3 runs, within 0.7 s, where one asker
    is answered in 0.5 s with 3.2 GiB held: that is what the joins hold as they
    run. A reader of 4 GiB on 8 threads was ended by the first in 2 of 3 runs of
    a minute, and by 26 mixed heavy questions in 1 of 3; 1.0.2 was not asked at
    that size. Fewer questions at once (`--max-questions`) or a lower
    `--memory-full-mib` is what there is against all of it.
  - What a question that was given up still holds is counted as on its way back
    for up to 0.4 s, and no other is given up for it meanwhile.
  - A long text that is made of each row in a `where`, a `having` or an `order
    by` is made of a whole batch, and is refused for memory (507) where fewer
    rows would have fitted.
- **With `--memory-waiting` a question refused a second time waits in vain**, as
  is said above: the room it was given the first time is counted as taken still.
  The setting is new and is off unless it is given.

- **What a reader holds of questions that are still arriving, bounded.** 1.0.2's
  list has it as planned for this release, and it is as it was there: a reader
  keeps the body of a question as it arrives, up to `--max-question-bytes`, with
  no limit of time on one that comes slowly or never ends and no bound on how
  many arrive at once, at `/api/v1/sql`, `/api/v1/explain` and `/mcp`, and at
  this release's own `/api/v1/attributes` and `/api/v1/attributes/values`. What
  helps is what 1.0.2's entry names: tokens, which leave it to those whose token
  may ask; something before the reader that takes a question whole before it
  hands it on, and bounds how many it takes at once and for how long (advice,
  and not run); and, where questions are short, a smaller
  `--max-question-bytes`, with which each holds less. This release's own
  programs were not measured for it. A build on the way to it, a reader of 8 GiB
  without tokens, was ended by 5,434 connections that each sent nearly a MiB of
  a question to `/api/v1/sql` and kept the last of it back, about as many as end
  1.0.2.
- **What the requests under way at an ingest server hold, bounded together.**
  Planned for this release by 1.0.2's list too, and as it was there: each may be
  256 MiB decompressed, every connection may send one at a time and one of
  HTTP/2 as many as 200 at once (by reading the code, not by a run), and none is
  counted before it is in the log. The requests that `--ingest-memory-mb` counts
  ("What an ingest server holds is counted in one place", above) are those in
  the log that wait for a batch; those under way it sees only in what the whole
  process holds, and it bounds neither how many they are nor what they hold: one
  that waits for room waits with its body held. A smaller `--max-decompressed-mb`
  has each hold less and does not bound how many there are: one worker of 1.0.2
  in 3 GiB took two of 256 MiB at once and eight of 120, and was ended by four
  and by sixteen, and it was not run again for this release ("A request that is
  more than one file" in docs/running.md).
- **Folds of late rows beside one another where each is large, on the
  defaults.** Since 1.0.2 the folds of a process share a room for what they put
  by on the scratch disk (`--merge-fold-room-mib`: 8 GiB unless told, or less on
  a small disk or in memory), and a fold is given its part of it before it reads
  a row: a third of what its rows come to with every value written out, but 256
  MiB at the least or all they come to, or the whole room where that is less.
  One whose part is not free waits for another to end. So as many folds are made
  at once as have their parts in the room together, and where no two have, one
  at a time, though a server has up to four merges of old files and folds under
  way at once (`--merge-old-jobs`). 1.0.2's list did not have it, and the
  documents said of a small room only that it makes more files of a day. After a
  load of ten thousand million rows of the hard corpus with the room it has
  unless told, 3.5% of them late, the 30 folds had some 11.5 million rows each
  and asked for 3.9 to 5.1 GiB (computed from the footers of the files they
  wrote): no two that followed one another had room in the 8 together, and one
  ended every 75 to 97 s with about one processor at work, where 1.0.1, which
  has no such room, made about four at a time. The table was at rest 2,655 s
  after its last commit with 1.0.2, and 2,666 and 2,670 s with this release's
  candidate, for 855 and 864 with 1.0.1; its rows were acknowledged, committed
  and merged within 2% of one another in all of them (on machines of 16
  processors and 64 GiB). With `--merge-fold-room-mib 32768` and nothing else
  changed the candidate made about four at a time again and was at rest after
  920 s (one load; the least that would do was not looked for). What that cost
  there: the disk of the log and of what folds put by held 20.0 GiB more than at
  rest at the most, for 5.4 to 6.4 with one fold at a time and 19.0 and 19.7
  with 1.0.1 (looked at every 30 s). What it costs in memory these loads do not
  say: the process held 7,765 MiB at the most while four ran and 3,707 to 5,398
  with one at a time, but 1.0.1's two loads held 4,429 and 8,522, and the loads
  lay up to 2.8 GiB apart at their last commit, before any fold. No rows came in
  while the folds ran, and nothing was asked of the table but one question every
  30 s. By the source and not by a run: a fold is counted as 2 GiB of the
  quarter of its memory that a server's merges of old files may need together,
  so whatever the room a server needs 16 GiB for two at once and 32 for four,
  and a machine sold as 16 has a little less and makes one; and a fold that
  waits for its part keeps its place and its 2 GiB, so where such folds have all
  the places, or all of that quarter, merges of old files wait behind them. A
  larger room also moves what is left unfolded, which is measured by eight times
  the room, 256 GiB for 64 ("What is not folded" under "Rows that come late" in
  docs/running.md); no load tried that. A fold that waits for its part has its
  place among the merges of old files and is counted in
  `siglake_old_merges_in_flight` as one at work is: nothing counts it apart, and
  no line of the log names it. docs/running.md had it among
  `siglake_old_rows_waiting`, which was nothing in these loads with four or five
  folds still to be made. What shows it, on a server that takes no rows, is
  `siglake_old_merges_in_flight` at four for many minutes with about one
  processor at work, and `siglake_folds` going up by no more than one in any
  half minute, where with four at a time it went up by three or four in some. A
  thousand million rows of the same corpus have too few late rows a day to be
  folded, and were at rest as soon as with 1.0.1 (394.7 s after the load began
  for 394.2). docs/running.md says how the room is shared and what a larger one
  did there ("What it costs" under "Rows that come late").
- **What else 1.0.2's list names that this release did not mend.** These are as
  that list has them, by a reading of the source but where a run is named: a
  reader past `--memory-high-mib` that reads one row group at a time and has the
  others wait for as long as that lasts (in runs of a build on the way to this
  release, on the defaults, beside 24 askers of a long funnel, 18 of 100 short
  questions were refused and one waited 54 s; two settings to be tried against
  it are in "A question refused for the memory that others hold can wait for
  it", above); a question refused for memory within a second of a large
  question's end; some questions of 128 steps or more over one another that do
  not end before their time is over; what a log has committed once it made no
  commit for more than thirty days, whose rows may then be in the table twice; a
  subquery without columns as an argument of an aggregate, which is answered 500
  though the fault is the question's, as this release's candidate did when it
  was asked once; and the merges of `siglake compact`, which go by the
  processors and not by the memory unless `--jobs` and `--old-jobs` say less.
  The two causes in DataFusion, which that list had as planned for this release,
  are there still, and the reader works round them: the one by which a column's
  type is asked anew for every file it now works round by making long columns
  first ("A column that a filter would write out long is made first and then
  asked", above). A live tail and a query language for metrics are not in it,
  and no release is named for either. Two were not asked of this release, so it
  is not known whether they are as they were: a grouping by names of megabytes,
  and a pattern that is each row's own text.

## 1.0.2, 25 December 2026

### Moving from 1.0.1

- **A reader without tokens refuses a request that bears an `Origin` it
  was not told of, and on loopback one under a name it was not told
  of.** Three things change for a reader that ran on 1.0.1 without
  tokens, and nothing for one with tokens:
  - What stands in front of such a reader on the same machine and hands
    on the name it was itself asked under (a proxy that keeps the outer
    `Host`, the reader on `127.0.0.1`), and a name of your own that
    leads to its loopback address (`host.docker.internal` from a
    container of Docker Desktop among them), is refused (403) until the name
    is listed
    where the reader is started: `--allow logs.example.com`. So is a
    proxy that asks under a name of its own making: nginx sends what its
    `proxy_pass` names, which is the name of a group of servers
    (`upstream`) where it names one, until that name is listed. A reader
    that listens on loopback only, which is the default, answers under
    `localhost` and under an address in figures, and under no other
    name it was not told of. A name under `.localhost` is such another:
    `--allow .localhost` lists them all.
  - A dashboard that asks the reader straight from a browser, and one
    whose backend hands the browser's `Origin` on, is refused (403)
    until its origin is listed: `--allow https://grafana.example.com`. A
    request that bears an `Origin` the reader was not told of is refused
    at every address.
  - A request with more than one `Host` is refused where the name is
    held.

  The `siglake` client, a collector, an agent and `curl` bear no
  `Origin` and are refused for none. A reader that listens wider than
  loopback (in a cluster, in Compose) is answered under every name as
  before, until names are listed. A refusal says which origin or name
  was refused and names the flag, and
  `siglake_query_requests_refused` counts them by `why` ("What a web
  page is refused" in docs/running.md).
- **A request at a gRPC address must say that it is gRPC**: its content
  type begins `application/grpc`, as every gRPC client's does. One sent
  by hand without it (`curl`) is refused with 415 until it says so. Why
  is under Fixed.
- **A server's `/heap/collect` is asked by POST** (`curl -X POST
  host:4318/heap/collect`), where 1.0.1 took a GET. It is there, as
  before, only of a server started to be looked into
  (`SIGLAKE_HEAP_COUNT`, `SIGLAKE_HEAP_SITES`). Why is under Fixed.
- **An answer sent whole of more than 512 MiB of rows is refused** (507,
  kind `memory`), where 1.0.1 sent it if it had the memory: ask for fewer
  rows or columns, or for a form sent as its rows are read (`Accept:
  application/x-ndjson`), or start the reader with a higher
  `--max-answer-bytes`. Why is under Fixed.
- **A question that would take long to plan is refused** (400, kind
  `question`), where 1.0.1 planned it for a minute or for as long as the
  memory lasted. The one an ordinary asker may meet is a column that a `case`
  cleans in each of several `with`s one upon another, and that rows are then
  filtered or joined by. How many such steps pass goes by how often the `case`
  names its column, in a `when` and in a `then` alike: seven with one `when`
  (`case when a = '' then null else a end`), six with two, or five in a join,
  four with five, and **two with twenty**, as one that maps names to names may
  have; a list of 20 values that rows are filtered by takes one step more off
  each of these but the last. 1.0.1 answered one step more of each, or two with one `when`, in 0.2 to
  2.2 s and with 0.4 to 3.1 GiB over 44 files of one row group each; the step
  after that ended it, at 8 GiB. This release would answer those too, with less
  (under Fixed), but over one file of thousands of row groups they hold a
  processor for up to 40 s, and the count does not see which it is ("Not in it
  yet"). So it refuses them everywhere.
  Write the rules as one `case` of more `when`s, which may be thousands; or as
  `case a when 'x' then 'y' ... else a end`, which names its column once for
  all its `when`s, and of which seven steps pass, six in a join; or join a
  small table of the names. It is so whatever the filter asks of the column: a comparison, a list,
  `like`, a join, and what is made one of these, as `starts_with(a, 'x')`,
  `regexp_like`, `array_has`, `a = any([...])`, `coalesce(a = 'x', false)` and
  `(a = 'x') is true` are. Another is a funnel each of whose steps asks the one
  before for its count in a `select` of its own, at 22 steps: join the step
  before (`cross join step1`), or put the steps under one another and take the
  one before with `lag(a) over (order by step)`. How much is planned for one
  question is `--max-planning-seconds`, 10 unless told. A reader started with
  more answers more of them, though not all: of five chains of a `case` that
  1.0.1 answered, of five and six steps, 20 answers one, 40 three and 80 four.
  With 0 it answers all that 1.0.1 did but what is too deep, and what ended
  1.0.1 may end it. The bounds are in "What a question may take" in
  docs/sql-endpoint.md, and why is under Fixed.
- **A question that takes much of a reader's memory may be refused**
  (507, kind `memory`), where 1.0.1 answered it or was ended by it: more of
  what questions take is counted, a sort is counted at about twice what it
  holds, and the question that holds the most is given up where the reader
  comes near the end of its memory. Seen with nobody else asking:
  - `select count(distinct body)` over 180,000 different texts of 100 KB, 18
    GB of them, on a reader of 48 GiB: answered in 5 of 9 runs, at 29 to 31
    GiB, and by 1.0.1 in 3 of 3, at 40 to 43. Over 30,000 prompts of 64 KB,
    1.9 GB of them, on one of 8 GiB: in 4 of 16, and by 1.0.1 in 15 of 16. The
    same count of 6,000 values of 3 MB on one of 48 GiB: in none of 6, and by
    1.0.1 in 1 of 3.
  - `select distinct v ... order by v limit 1000` over 1,000 values of 3 MB on
    a reader of 16 GiB: refused in each of 11 runs, with less than half of the
    memory in hand, and answered by 1.0.1 in 5 of 10, with nearly all of it.
    Over 1,500 of them on one of 32 GiB: answered in 4 of 6, and by 1.0.1 in 5
    of 5.
  - The first or last long text of each group, over a table of few files
    ("Many long rows are read and put together by the text they hold", under
    Fixed, has the setting that answers it).
  - The latest 10,000 keys by `max`, of keys of 4,200 bytes, on a reader of 8
    GiB: refused about once in 20 asks (20 of 380), and in none of 60 by one
    of 16 GiB.
  Ask for fewer rows or a lower `limit`, or give the reader more memory, or
  its questions more of it: with `--questions-memory-mib` at three quarters of
  the reader's memory the count of 18 GB and the first 1,000 of 1,000 values
  were answered, asked alone. Why is under Fixed.
- **A gzip body with bytes after its end is refused** (400, or 413 where
  the last four of them say a size that is too large), where 1.0.1 passed
  over them: a new line that a script put after the compressed bytes, for
  one. Send the compressed bytes alone. Why is under Fixed. A body of
  several members that 1.0.1 or 1.0.0 answered and left in its log is
  replayed with all of them, which is more rows than that release would have
  stored of it, or, where all of them are no request this server takes, with
  its first alone, as that release would have: the start then says so in its
  log, with the bytes and the rows that are left out.
- **The manifest's liveness probe of a reader asks `/healthz`**, which 1.0.1
  and 1.0.0 answer with 404: they were asked whether the port is open. Where
  you put an image of those back, put the manifest of that release back with
  it, or Kubernetes starts the reader again about every minute. Why is under
  Fixed.
- **A server holds its `--wal-dir`**, by a lock on the directory and on a
  file `held` that it makes there. Beside a server of this release at work,
  a second one of this release refuses to start. A server of 1.0.1 or 1.0.0
  takes no hold and is not stopped by one, and this release does not see one
  that is already at work: a second server started on the directory of one at
  work, where either of the two is of 1.0.1, starts, says nothing of the
  other and commits again the rows then in the log. In three trials of
  827,472 rows sent to the first, 127,072 to 129,072 were stored twice. Stop
  the old server before the new one is started: the two on one directory at
  once were never safe.
- **A start says what is damaged in its log, keeps the file and goes on
  with every request it can read**, where 1.0.1 went on without a word
  and without the rest of the file. Damaged files are kept under
  `damaged` in `--wal-dir` until you clear them away, and
  `siglake_wal_damaged_kept_bytes` is above nothing for as long as any is
  there: alert on it, and on `siglake_wal_damaged_files`, which counts a
  damaged file also where it could not be kept. What a loss of power
  left at the end of a file on ext4 and on XFS was read as a torn end
  and not as damage at every point we measured, one record of each. It
  is not every end such a loss can leave: a request's beginning with
  nothing after it in its block, nothing that runs past a block in
  blocks that were written, and the later blocks of a write without its
  earlier ones are damage still. On a file system that cannot be asked
  which bytes of a file it wrote (NFS, a FUSE mount) a start after a
  loss of power may say damage of a file in which nobody was
  acknowledged anything; and one that can show a file blocks it never
  wrote (ext4 mounted `data=writeback`) is unfit for the log ("A log
  that is damaged" in docs/running.md).
  `--wal-stop-at-damage` has the start stop instead, and whoever may
  send requests can bring such a stop about, with a request made for it
  and a kill in the middle of its write. A log that 1.0.1 was
  killed on is read as before: its torn end, the request it was cut short
  in, is left out, and now said.
- **A server does not go on where the name of a log cannot be read**,
  or reads and is no name, or where the file `log-name` holds nothing
  in a log that has segments: 1.0.1 made a new name there, or took what
  it read, and rows could be put into the table a second time (under
  Fixed, below). A start reads the name of the server's own log, and
  ends where it cannot. Of a table's log it reads the name only where
  that log holds a segment, and ends likewise; a table's log without a
  segment is passed over, the server says it is ready, and the first
  request that names the table is told to send again, as is each after
  it. A start ends likewise where the file `kind` of the log of a table
  that nobody has made yet cannot be read, or names no kind, and that
  log holds a segment. A start while the catalog is away opens no
  table, and does not end there: the server is not ready while the
  table is unopened. And a log that 1.0.0 or 1.0.1 has run under
  something that is no name, which its file has held since the log's
  first start, is refused now wherever its name is read: at a start,
  or, for a table's log without a segment, at the first request that
  names the table. No name is typed into its file: the files that its
  entry in the table says are committed are moved out of the log,
  `log-name` is removed, and the server makes the name. "The name of a
  log" in docs/running.md says how each of these is started again.
- **A table without a catalog that more than one program writes: move
  every one of them, and first the one that runs its upkeep.** From
  1.0.2 a server and a compactor of such a table look for the table's
  newest version before a commit made after a quiet minute, and after
  each commit look at the version the commit was made from (under Fixed:
  "A writer that fell behind the versions upkeep retires"). A table is
  held by that once every program that commits to it does so, the
  compactor and the commands too (`siglake merge`, `pack`, `retention`,
  `upkeep`): one of 1.0.0 or 1.0.1 beside commits as it did, and its
  upkeep retires a version put under the table's line as it would an old
  one, with the files it alone names. Move first the program that runs
  the table's upkeep, which is the compactor where there is one; where
  servers take the upkeep in turns, stop them and start them together.
  Where versions are kept for a minute or more, and the default is 32, a
  writer of this release that was left silent looks first and puts
  nothing under the table's line, unless the version it holds is itself
  not of the line, so an older upkeep finds nothing of its to retire.
  What the order is still for is a writer of this release that does put
  there: one held up between that look and its put for longer than
  versions are kept less the minute, as one cut off from the store in
  the middle of a commit is, or one of a table whose versions are kept
  for less than a minute. Where such a writer then finds its version
  gone, a server stops and commits the rows from its log when it is
  started again, in files of its own, but for an older writer beside
  (below). But where its look comes while the older pass is at its
  deletes, which take the files first and the version last, the writer
  finds its version there and the next name free, takes the version
  away, and makes the commit again on the newest version, of the same
  files, which the older pass has deleted. The table's newest version
  then names files that are not in the store: the commit's data file,
  its index file and its manifest. A reader's questions that come to the
  file fail (`read the footer of data/….parquet`), and its look for a
  newer version says `manifest … is missing`; a merge that takes the
  file fails every time (`a merge failed, … times running … no such
  object`); where the version has no file list, its writer having
  stopped before it wrote one, this release's upkeep fails at it at
  every pass (`names objects that are not in the store`); and nothing in
  this release mends it. A commit's files are not looked for before it
  is made again. So where versions are kept for less than a minute, or a
  writer may be cut off from the store for as long as versions are kept,
  stop every writer of the table and start them together; else move the
  writers soon after the program that runs the upkeep. One of 1.0.0 or
  1.0.1 still commits at freed names whenever it falls behind, for as
  long as it runs: this release's upkeep leaves those versions and the
  files that hold their rows, and counts them, a run of them that
  reaches up to the table's line once it is older than versions are
  kept, so watch `siglake_upkeep_versions_apart` meanwhile.

  A server of such a table that finds a commit of its rows put under the
  table's line and, as far as the table says, not in it, stops. It
  prints `commit failed: version … of the table at … was put for this
  commit and is not the table's newest …` and ends, the whole program
  with every table it serves, as it does wherever it gives a commit up
  (a write the store refuses is tried again each half second, and is
  not given up), and as at a kill: under `--wal-sync none` what was
  answered and not yet written to the log is lost. Started again, it
  reads its log and
  commits those rows, but for an older writer beside: whatever starts a
  server again where it has ended does all there is to do, and "Not held
  yet" there says what an older writer changes in that, and what to look
  at where one stops so more than once. A log's directory is one
  server's own. Two servers that run over copies of one write under one
  name, and each takes the other's entry out of the table (["The name of
  a log"](docs/running.md#the-name-of-a-log)).

  A writer of such a table must be allowed to list and to delete under
  the table's `metadata/` in the store. A commit of such a table costs
  one request more, which reads the document of the version before, and
  so does each asking who keeps the table; a commit made after a quiet
  minute costs three requests more. `/stats` and `/metrics` have four
  new counts and a gauge, which are at nothing where versions are kept
  for longer than any writer of the table is held up, but for the look
  after a walk and the listing that a writer left silent counts at its
  next commit (["What to watch"](docs/running.md#what-to-watch) says
  when they rise), and `siglake upkeep` prints `versions_apart` where a
  table has versions that are not of its line. For a table kept in a
  catalog two things change, both in the entry a server's commit of rows
  writes for its log (`siglake.wal.<log>` among the table's properties).
  A commit that did not land is looked for by that entry as well as by
  its snapshot, and so is not made a second time where its answer was
  lost and its snapshot has left the metadata since. And a commit takes
  another log's entry out once its own server's clock says the entry is
  thirty days old, where 1.0.0 and 1.0.1 went by the commit's own time,
  as a server of either beside still does ("What a log has committed",
  under "Not in it yet"). Such a table's commits ask its store and its
  catalog what they asked before.
- **An ingest server that may use less than 32 GiB keeps less for its
  merges, unless it is told.** `--merge-keep-mb` was 4,096 whatever the
  memory. Where the process may use less than 32 GiB (its control group's
  limit, or the machine's memory) the default is now a sixteenth of that,
  or a quarter of what it has beyond 16 GiB where that is more: 512 at
  8 GiB, 1,024 at 16, 2,048 at 24. A merge there reads again from the
  store the files that were not kept, where it read nothing back before;
  what that costs is measured under "An ingest server in a small
  container" in docs/running.md. The default follows the memory and
  not the workers: a server of few workers in 16 GiB keeps 1,024 MiB
  too, and its merges read back from the store where they did not. A
  server that is told `--merge-keep-mb` goes by what it is told, and
  `--merge-keep-mb 4096` gives back what was kept; one that may use
  32 GiB or more keeps what it kept. The memory its requests may hold
  before one waits (`--max-segments`) is likewise held to an eighth of
  what the process may use where it was not told, and never to less than
  one segment an ingest thread: on its defaults (as many ingest threads
  as workers, segments of 32 MiB) that changes nothing for a server with
  2 GiB or more a thread. A server says both at its start.
- **The move was tried there and back, with senders and askers at work**,
  on one machine, its tables in a catalog. A server of 1.0.1, its
  compactors and its reader were replaced by this release's while logs,
  spans and metric points were sent and questions asked: the server stopped
  in order in one pass and killed in another; this release's server killed
  and 1.0.1's started on its log in a third; all three replaced in order and
  put back in two more. In every pass each row acknowledged was in its table
  once: 33 to 115 million log records, as many metric points and 0.13 to
  0.50 million spans a pass, counted by the senders, by DuckDB and by each
  release's reader, every row compared with every other. No sender was told
  an error. A server was away for 0.4 to 0.7 s at a change, and for 3.4 to
  7.6 s where its stop waited for a merge, as a stop does in both releases:
  the rows were all in their tables half a second after the signal. A reader
  was away for 0.4 to 0.7 s and no question was cut off; 38 fixed questions
  had the same answers from both releases' readers, one sum of decimals to
  its last digits, which 1.0.1 gives differently from one asking to the
  next. Each release starts on the other's log and reads the other's tables,
  this release's compactor merged 70 files that 1.0.1 had written, and a
  request sent again a second later was known by either release, whichever
  had logged it. Not tried: tables without a catalog, and a server short of
  memory.

### New

- **`--allow` on a reader lists the origins whose pages may ask it and
  the names it may be asked under** (or `SIGLAKE_ALLOW`, which the flag
  takes the place of whole). A reader without tokens answered whoever
  reached its address, a page open in a browser on the same machine or
  network among them: the browser makes the page's requests from where
  it runs, and a page can point a name of its own at an address inside
  the network. Such a reader now holds every request, before anything
  else of it is looked at, to its `Origin` (one that is not listed is
  refused) and, where it listens on loopback only or once a name is
  listed, to the name it asks under. A page of a listed origin is
  answered with `Access-Control-Allow-Origin` naming it, and what a
  browser asks ahead of its request is answered; no reply names every
  origin or allows credentials. What is written without a scheme is a
  name, whatever was meant, and the reader says when it starts what it
  took as origins and what as names. A reader with tokens refuses no
  request for its origin but at `/mcp` (below), since a page has no
  token, and told of nothing it answers as it would without the flag,
  byte for byte. Told
  of a name it holds every request to its name as a reader without
  tokens does, `/readyz`, `/api/v1/version` and `/metrics` among them,
  which ask for no token. **What is still open:**
  - A reader without tokens that listens wider than loopback, with no
    name listed, can be read by GET by a page in a browser inside that
    network, under a name the page points at it: what the reader says of
    itself and the names of its tables, and no rows. It says so when it
    starts. Listing the names it is asked under closes it. Tokens close
    it but for the three addresses that ask for none, which listing the
    names closes there too.
  - What a page has a browser fetch by GET without reading it (an
    image, a frame, a `fetch` told `no-cors`) bears no `Origin`, and is
    answered under a name the reader knows: the page reads nothing, and
    the work of the answer is done. `Sec-Fetch-Site` is not looked at.
  - A reader on loopback behind a proxy that rewrites `Host` to the
    reader's own address cannot see the name the proxy was asked under:
    hold the name at the proxy.
  - A server is not held so in this release. Without tokens, a page
    under a name pointed at a server posts rows to it and reads its
    `/stats`, `/metrics`, `/heap` and `/heap/allocator`; a page of
    another site cannot post (it could through a gRPC address, which is
    mended: see Fixed). Tokens close the posting and not the reading:
    those four ask for no token, and such a page reads them of a server
    with tokens too, which is the server's own counts and no
    workspace's or table's name. Run a server with tokens, and to close
    the reading keep its port from networks that browsers are on.
- **A reader answers the Model Context Protocol itself, over HTTP at
  `POST /mcp`.** A host that reaches a server by an address is given the
  reader's and a header with a token, and installs nothing. The tools,
  their schemas, the guide and what a model is told are `siglake mcp`'s,
  by the same code, and a test holds the two to the same bytes in both
  eras of the protocol. A call of a tool is the request it would be at
  the reader's own addresses with the caller's token, held to the token's
  workspaces: one that reads rows (`query_sql`, `describe_table`) is a
  question, with a question's place, time and memory, counted as one and
  told that its time is over when a question is; a plan and the list of
  tables take no place, as at their own addresses. The token is asked
  for before a request's body is read. Revision `2026-07-28` and the
  revisions that begin with `initialize` are answered, with nothing kept
  between requests and nothing streamed; a call is ended by closing its
  connection. A request that names an `Origin` the reader was not told of
  (`--allow` lists one, for every address) is refused, whatever its
  method, with tokens and without, and is told which origin it was. As
  many answers may be held for their askers as the reader answers
  questions at once, each its rows two to three times over, and one
  that is not taken is let go of. It is on unless the reader is started
  with `--no-mcp`; `--allow`,
  `--mcp-max-rows` and `--mcp-max-bytes` say the rest, and `/metrics`
  counts the requests under names that are the reader's own. There is no
  OAuth. The reader's program is 0.6 MiB larger for it (0.4%). It has
  been asked by curl over HTTP/1.1 and HTTP/2 in both eras and by the
  official Python SDK's client (`mcp` 2.3.0) in each of its modes.
  [docs/mcp.md](docs/mcp.md#over-http-from-the-reader-itself) has the
  whole of it.
- **A reader can hold its long questions apart.** Off unless set. With
  `--long-mib` or `--long-rows` a question is long by what its plan may
  read, or as it runs once it has read more than `--long-mib` or run
  longer than `--long-after-s`, and with `--long-questions` the reader
  answers so many of those long by their plans at once: one more waits
  two seconds for a place, holding no other question's, and is then
  answered 503, kind `long`, with a `Retry-After` of 3 to 8 seconds.
  `--long-partitions` and `--long-scan-partitions`
  plan them for fewer partitions and streams. Under the mix made to
  break the reader, with a question long past 1 GiB planned or 20
  million rows grouped, two of them at once and those planned for 4
  partitions and 32 streams, 8,951 of 9,000 short questions were
  answered, at a median of 0.8 s, where the turns alone answered 6,714
  at 4.5 s in a run of the same hours. What it does not
  do, a question that becomes long as it runs first of all, is in
  [running.md](docs/running.md#holding-long-questions-apart).
- **A workspace can be held to so many questions at once.** A reader
  takes the file of limits a server is given (`--limits`) and of it
  `questions_at_once`: one more question that reads the workspace's
  tables is answered 429. Off unless the file has the key, which a server
  of 1.0.1 or before does not know: bring the servers to 1.0.2 first.
  ([running.md](docs/running.md#what-a-workspace-may-ask-at-once))

### Changed

- **A count by two columns that the index answers takes a fifth to a quarter
  less time.** Rows of one value of the second column come in runs that
  share a value of the first. The step for each row was a call, and each
  run's end a look-up in the table of pairs; a row is now a comparison and
  an addition, a run that ends is set down in a small table of the first
  column's values, and the pairs are looked up once for each value of the
  second column. On ten billion rows of logs in 357 files, asked of a reader
  just started and asked again, the count by severity and service took 5.8
  and 6.0 s and takes 4.5 and 4.6 s (63 processor-seconds to 43), the same
  count within ten days 1.4 and 1.0 s and takes 1.0 and 0.8 s, and the same
  count behind a filter 3.6 and 3.5 s and takes 3.4 and 3.3 s, each with
  the same rows. Nothing more is read or held.
- **A count of rows chosen by a filter the index answers, by a column whose
  values each hold a large share of the rows (a severity, a scope among a
  few), takes a fifth to a third less time once what it reads is kept; by a
  column of many values it takes what it took.** The gain is where a counted
  value's rows are kept as a bit for each row of a row group, which they are
  when the value is in more than about one row in eight of it; rows kept as
  a list are counted as before. The bits are counted against the rows the
  filter chooses 64 at a time, by the one column or with a second. Each 64
  were eight bytes copied by a call, because a bitmap's last bytes may be
  fewer than eight; eight whole bytes are now read as they lie, and only
  those last bytes are copied. On a billion rows of logs in 98 files, asked
  again of a reader that keeps what it has read, the count by severity of
  the rows that hold two words took 48 ms and takes 33, and the count by
  severity and scope of the rows that hold either of two words took 96 ms
  and takes 74, each with the same rows.
- **A count by a column of the rows a filter chooses takes up to a seventh
  less time where the counted values' rows are kept as a list, and the same
  time from one build to the next.** A value's rows in a row group are kept
  as the differences between them, a byte for a row fewer than 128 rows
  after the one before, and were walked a row at a turn: two branches taken
  at every row, and a third to ask whether the chosen rows reach as far as
  the row. What such a walk costs follows where a build happens to lay
  those branches: of sixteen builds of the reader that differ only in where
  the walk lies, four bytes on from one to the next, two counted a quarter
  slower than the other fourteen. A value most of whose rows are a byte
  apart (its list has fewer bytes past one a row than an eighth of its rows)
  is now walked eight rows at a time: where the next eight bytes are eight
  whole differences and the eighth row is within the row group, the eight
  are taken on that one asking, with nothing asked of each; and where the
  chosen rows reach to the row group's end, whether they reach a row is
  settled once for the row group and no longer an answer the count waits
  for at each row. Any other row is taken by itself, and every row of any
  other value, as all were, and a list that is wrong is refused with the
  same words at the same row. The rows of a word a filter asks for are
  walked the same way.

  On a machine of sixteen processors, each asked again of a reader that
  keeps what it has read and each with the same rows: of a billion rows of
  logs in 98 files, the count by severity of the rows that hold two words
  took 33 ms in fourteen of the sixteen builds and 35 to 36 in two, and
  takes 28 in all sixteen (the counting itself 484 to 508 million cycles of
  a processor, 614 to 631 million in the two, and 358 to 364 million in
  every one); of a billion rows of more than seventeen thousand services,
  the count by service of the rows that hold a word took 174 to 177 ms, and
  192 where a build laid the walk badly, and takes 163 to 164; the count of
  the rows that hold a phrase and a word took 88 ms and takes 85 to 86. A
  value most of whose rows are further apart costs what it cost: counted
  over lists made for it, rows two bytes apart take the 28 instructions a
  row they took, where rows a byte apart take 13 and took 22. One kind of
  value costs more than it did: one just under the line whose rows a byte
  apart come seven or fewer at a time between rows further apart. Eight are
  asked for at nearly every row of it and hardly ever found, and a row
  costs 30.8 instructions where it cost 22.8: 4.3 cycles of a processor
  where it cost 2.7, in the build that was measured.

- **A filter that asks for a word whose rows are kept as a list and lie
  next to one another chooses them in about a third of the time it took,
  and a count behind such a filter took 28 ms and takes 20. The further
  apart the rows lie the less is gained, and rows sixteen or more apart
  cost the instructions they did.** A word's rows in a row group
  are put into a set of the file's rows, a bit a row and 64 rows to a word
  of the set. Each row's bit was put into its word as the row was reached,
  and where the next row is of the same word its write waits for the one
  before: a list of rows next to one another cost 4.3 cycles of a processor
  a row to add, where rows a word apart cost 2.0. Where the walk takes eight
  rows at once (a value most of whose rows are a byte apart) and the eight
  are of one word of the set, their bits are now put together and the word
  written once. Eight rows of more words than one are put in one after
  another, and every row the walk takes by itself, as all were; the set is
  the same after, and a list that is wrong is refused with the same words,
  the rows before the wrong one in the set as they were. The walk also goes
  on from the eighth row by the sum it holds for the eight together, and
  no longer waits for the eight to be added up one after another as they
  are given: a count by a column gains by that too.

  On a machine of sixteen processors, each asked again of a reader that
  keeps what it has read and each with the same rows: of a billion rows of
  logs in 98 files, in sixteen builds of the reader that differ only in
  where the index's code lies, the count by severity of the rows that hold
  two words took 28 ms and takes 20 in every one (the adding itself 581 to
  584 million cycles of a processor, and 224 to 229 million; the counting
  358 to 365 million, and 324 to 334 million); in four of those builds the
  count of the rows that hold a phrase and a word took 83 to 87 ms and
  takes 80 to 84, by where a build lays the phrase's own loop, the adding
  in it 316 million cycles and 117 to 120 million after; and of a billion
  rows of more than seventeen thousand services the count by service of the
  rows that hold a word took 158 to 161 ms and takes 154 to 156. Added from
  lists made for it, rows next to one another cost 4.3 cycles a row and
  cost 1.5, rows eight apart 2.4 and 1.5, rows two apart by chance 3.8 and
  2.1, and rows four apart by chance 3.0 and 2.3. Rows sixteen to a hundred
  apart, of which no eight are of one word, cost the 14.4 instructions a
  row they cost, and rows the walk takes one at a time the 26 to 30: none
  of these lists cost more instructions than it did. Rows a hundred and
  two hundred apart by chance cost 3 to 6 per cent more cycles in the build
  that was measured (8.2 for 7.9, and 6.2 for 5.9) at the same
  instructions, and rows a thousand apart a tenth fewer.

- **A phrase passes eight rows of a word at once on the way to the row it asks
  for: of five questions that ask for a phrase, four take a twentieth less
  time and one a sixth less. A row can cost more than it did where eight rows
  are asked for and are not there, or are found and few of them are read: by 7
  to 52 per cent in the two lists made for it; in the phrases measured eight
  were asked for and not found once in 379 askings and once in 34. Of the
  questions timed for each release one takes longer by it: the count of the
  rows of a billion that hold their commonest pair of words as a phrase took
  464 to 474 ms in five builds before it and 512 with it. 1.0.1 takes 469 ms
  for it and this release 554: eight builds of the changes made since took
  517 to 554, this release's the most.** A phrase
  is looked for at the rows of its rarest word: each of its other words is
  asked whether it has the row and which of its rows that is, the rows asked
  for one after another in the order of the file. A word whose rows are kept
  as the differences between them was read on a row at a time from the row
  last asked for. Where the word is one the walk takes eight rows at a time
  (most of its rows a byte apart), eight of its rows or more are left, the row
  asked for is eight rows or more past the last one read and the next eight
  bytes are eight differences of a byte each, those eight are now added up at
  once: if the eighth row is before the row asked for all eight are passed,
  and if it is not they are read up to that row and eight are not asked for
  again on the way. What a word says of a row is the same, and a list that is
  wrong is refused at the same asking with the same words. The numbers the
  reading keeps (its place, how many rows it has read and the last of them)
  are held apart while it reads and put back once, where they were written at
  every row: that by itself gained nothing that could be told from where a
  build lays the loop.

  On a machine of sixteen processors, each asked again of a reader that keeps
  what it has read: of a billion rows of logs in 98 files, in eight builds of
  the reader each way that differ only in where the index's code lies, the
  count of the rows that hold a phrase of four words and a word took 80.4 to
  84.3 ms and takes 76.7 to 78.0, the phrase's own loop 2,363 to 2,543 million
  cycles of a processor and 2,205 to 2,254 million after; and in two of those
  builds each way the count of the rows that hold that phrase took 76.2 to
  77.3 ms and takes 72.9 to 73.5, the count of those that hold it or a word
  80.5 to 81.8 and 76.8 to 77.9, the count of its rows by the minute 72.2 to
  73.7 and 68.1 to 69.2, and the count of the rows that hold a phrase of eight
  words 31.3 to 31.6 ms and 26.3 to 26.5. Asked of lists made for it, in
  cycles for each row of the word: rows next to one another asked for at every
  eighth row of the file cost 3.0 to 3.2 and cost 2.2, at every sixty-fourth
  2.7 and 0.9, at every thousandth 2.7 and 0.8; rows two apart by chance asked
  for at every sixteenth row 5.3 and 4.3, at every thousandth 2.9 and 1.0. It
  can cost more in two cases, and two lists show them. Where eight are found
  and few of them are read: rows eight apart asked for at every sixteenth row
  of the file, where the row asked for is among the eight, cost 4.5 and cost
  4.9. Where eight are asked for and are not there: a word just under the line
  whose rows a byte apart come seven at a time between rows two hundred apart,
  where eight are asked for at nearly every row and hardly ever found, cost
  13.6 and 14.6 asked for at every eighth row, 4.2 and 5.4 at every
  sixty-fourth and 2.9 and 4.4 at every 4,096th. Where eight are found and
  none can be passed it need not: the rows next to one another asked for at
  every eighth row, above, have the row asked for as the eighth. In the
  phrases measured both cases are rare. The phrase of four words asked 59.8
  million times for a row that had to be read on to, through 190.9 million
  rows, 68.6 per cent of them passed eight at once: eight were asked for and
  not found 157,567 times, once in 379 askings, and found with the row asked
  for among them 4,876 times. The phrase of eight words asked 8.3 million
  times through 121.4 million rows, 93.0 per cent of them passed eight at
  once: eight were asked for and not found 245,373 times, once in 34 askings,
  and found with the row among them 111 times.

- **The latest few rows the indexes chose are looked for by 32 streams, and
  not by 128.** Under a sort that keeps a few rows by the table's time
  (`order by timestamp desc limit 20`) a scan's row groups are dealt latest
  first to its streams, and every stream begins one before the sort has said
  what it no longer needs; what is begun is read as it was chosen. With the
  128 streams a scan has (`--scan-partitions`) that was up to 128 row groups
  begun for rows the first few held. Where the table's indexes answer all
  that is asked of a row (a word, a phrase, a field's value, the time), the
  scans under such a sort have 32 streams between them now, whatever the
  reader's threads and the machine's processors: what a stream waits for is
  the store, and 32 answered a common word soonest on sixteen processors, on
  32 and on 64. A question that bounds the time inside a file is answered by
  two scans, of the row groups its range holds whole and of those it ends
  within, and they share the 32 by their row groups; 32 scans under one
  sort and more, as a union of that many selects has, have a stream each.

  A scan that checks the rows it reads has the streams it had: one given
  something to ask of each row that no index answers (`body like '%…%'`,
  and anything asked of the time but that it be before a time or after it,
  which is a bound of the question's range). Where an index's answer is not
  exact, the rows it names are checked: a phrase where the index holds no
  positions, and a short word, make every scan of the question such a scan,
  and an attribute a file's keys name the scan of those files. The figures
  below for a word are of words the index answers, and do not hold for
  those. Whether the rows that pass lie in a scan's first row groups or in
  none of them is not known before they are read, and the two want opposite
  counts.
  By 32 streams, 64 and 128, on sixteen processors and on 64 alike: the
  hundred latest rows of a common word with such a comparison beside it,
  found in the first of 1,908 row groups of a billion rows, took 0.29 to
  0.30 s, 0.44 to 0.47 and 0.77 to 0.85; a comparison of the text that no
  row passes, which every row group is read for, took 9.4 to 10.1 s, 6.6 and
  6.5 to 6.6 of a billion rows (7.5 GiB) and 105 to 113 s, 65 and 64 of ten
  billion (74.8 GiB); and the same of a column of few bytes took 3.8 to 3.9
  s, 1.1 to 1.2 and 0.6 to 0.9 of a billion rows. Fewer streams would cost
  such a search of logs for what is not there more seconds than they would
  save one whose rows are found at once, so such a scan is read as it was.
  (Not every such search: of 109 GiB of spans with long text, in row groups
  of 59 MiB where the logs' are 4, a word no call holds took 94 s by each
  count.)

  Three kinds of sort have the streams they had as well. One whose scans
  are left no more than 48 row groups, half as many again as 32: the hundred
  latest rows that hold a rare word, of a billion rows of logs, are spread
  over 41 row groups, 35 of which reach as late as the hundredth of them,
  and those are read soonest together (217 ms by a stream each, 253 ms by
  32, on sixteen processors). One that keeps as many rows as its scans are
  given to read, or more, which reads every row group whatever it is told: a
  hundred thousand rows asked of a word that 50,565 hold, in 117 row groups,
  took 410 ms by a stream each and 506 by 32. What a scan is given to read
  is what the indexes chose for it, the rows of a row group its range ends
  within all counted, and the rows of every scan under the sort are counted,
  of one that checks its rows as well; a sort that keeps all but a few of
  them is held to the 32. And one whose scans were planned with no more than
  32 streams between them.

  On a machine of sixteen processors, each asked again of a reader that
  keeps nothing of the data and each with the same rows: of ten billion rows
  of logs, the hundred latest rows that hold a common word took 0.80 to 0.96
  s and take 0.33 to 0.47 s (662 to 720 MiB read, and 138 to 166), those of
  a rare word in 71 row groups 0.44 to 0.49 s and 0.40 to 0.41 (239 to 243
  MiB, and 140 to 149). Those of one service of many, a few rows in each of
  208 row groups, take what they took within what two askings differ by,
  0.32 to 0.34 s and 0.28 to 0.34, for a third of the bytes (55 MiB read,
  and 17). The hundred thousand latest that hold a common word took 1.31 s
  and take 0.62.
  Asked since a time as well, the hundred latest of the common word took
  0.84 to 0.97 s and take 0.38 to 0.46 (708 MiB read, and 151); with a
  comparison beside the word that each row is read for, they take what they
  took (1.36 to 1.38 s, and 1.35 to 1.43; 1,155 MiB read by each, in two
  scans of 279 row groups).

  On a machine of 32 processors, the same three tables of ten billion rows
  asked by 128 streams and by 32: a common word's hundred latest rows took
  0.80 to 0.81 s and 0.32, a rare word's 0.45 to 0.51 s and 0.39 to 0.53,
  one table of the three the slower by 32, and one service's 0.31 to 0.33 s
  and 0.29 to 0.31. That last is the one kind of question more streams
  answered sooner there, 0.26 to 0.28 s by a stream for each of its row
  groups, which read 55 MiB for 17. On a machine of 64 processors, by 32
  streams, 64 and 128: a common word's took 0.37 s, 0.52 to 0.56 and 0.82 to
  0.89, and a rare word's 0.43 to 0.54 s, 0.43 to 0.48 and 0.45 to 0.48.
  Scans under no such sort have the streams they had.
- **Questions take turns at the scans' room and at a table's rate of
  reads.** Both were one line, first come: a search of long text has a
  hundred row groups waiting for room at any time, a question answered
  through an index asks for gigabytes while its plan is made, and a
  question about one row group stood behind all of it. The row groups
  that wait for room now go by question: the one whose question holds the
  least of the room first, a question passed over for half a second
  before that, and a question's own in the order they came. The reads
  that wait for a table's rate are sent by what their questions have had
  of it, in bytes: the first read of the question that has had least is
  the next, so a question of a few small reads does not wait for a read
  of tens of megabytes of every other question before each of its own.
  A question that has had much is not kept waiting for as long as others
  come after it: once a read is the first of its own, the questions that
  come to wait later are sent no more before it than a second's bytes of
  the rate and the read that crosses that; then it is the next, behind a
  read of each question passed for as long or longer. A read sent so is
  counted as any other, so a question that comes for the first time
  after it is counted as having had what that read's question had had
  before it, and waits until each question that waits with less has had
  as much: for each no more than the read of the passed question that
  was sent before. And what was given past a read that no one waits for
  any longer stays with its question: the read behind it may be sent
  with less than a second's bytes given past itself. One task sends
  them: on a reader whose threads are all busy it runs late, and
  the reader then asks less of the store than its rate allows. A
  question that is gone has no turn from the moment the reader lets go of
  it, whether or not a thread has come to end what read for it: its row
  groups that wait are taken out of the line, and its scans' reads that
  wait for a table's rate are passed there, and those that come after
  are turned away. That moment is when the connection says that its
  asker went, for a tool's call at `/mcp` as for a question; a tenth of a
  second past its time at the latest, where its own work has not said
  that the time is over; and for one that fails while its plan is made,
  when the making ends. A read that had its time already is sent, and a
  reader with no rate turns none away. Nothing
  is set to have it, and a question that asks alone is read as it was.
  On a reader of 16 processors and 62 GiB with ten short
  questions a second: beside one search of long text 702 of 800 were
  answered, at a median of 6.4 s, and in two runs all 800 are, at 0.34
  and 0.36 s; beside two, 347 at 13.1 s and 800 at 0.35 and 0.38 s; on a
  reader held to 8 GiB, 52, and 798 and 800; beside a question answered
  through an index, nine in ten were answered within 12.4 s and are
  within 0.67 and 0.72 s. Short questions of the table a search reads
  are slowed more than the others: a service's latest spans took 0.15
  and 0.16 s with nothing beside them and 0.30 and 0.31 s beside two
  searches. The search takes as long as it did (96.9 and 96.6 s alone
  against 95.9 and 96.2; beside the short questions 104 s against 108).
  A reader asked for more than it can do holds more, because more of its
  questions get further: under a mix made to break it it answered 6,700
  and 6,718 of 9,000 short questions against 2,274 (5,738 and 5,886
  within ten seconds against 120), and held 54.4 and 56.5 GiB at the
  most against 46.3. What is
  promised of a turn, in row groups of
  other questions and in time, what is not, and what to watch are in
  [running.md](docs/running.md#long-questions-beside-short-ones).
- **The explain endpoint says what a plan's scans are planned to read.**
  The reply of `/api/v1/explain` ends with a line `planned:` that has the
  files, row groups, rows and bytes the tables' lists, indexes and
  footers leave to read, before any row is: the bytes as two numbers,
  what the chosen rows come to and the most the scans may read. It is
  counted to the plan itself, so nothing of a question planned at the
  same moment is in it. A question's `stats` say the bytes of each table
  as `bytes_to_read`, beside the three they said, and the four are the
  question's own count as well: a question that ran beside others has
  nothing of theirs in them, and one begun again because its table had
  moved on says the plan it was answered by. What each figure is, where it is more than will be
  read and where it has been read already are in
  [sql-endpoint.md](docs/sql-endpoint.md#asking).
- **Two more lines at `/metrics` and three at `/stats`.**
  `siglake_query_scans_waiting_row_groups` and
  `siglake_query_scans_memory_free_bytes` are the row groups that wait for
  the scans' room now and what of the room none has been given.
  `pace_late_us` is how long a table's rate stood unused with reads
  waiting for it because the reader's threads were too busy to send them,
  and `scans_late_us` how late the timer of the scans' room rang for the
  same reason. `pace_passed` counts the reads sent when a second's bytes
  of the rate had gone past their questions' first reads to questions
  that came later, whatever their questions had had.
  `pace_wait_us` now counts the wait that was and not the wait that was
  meant, so it has the timer's rounding to the millisecond in it: its
  figures are not to be set beside 1.0.1's.

- **The latest rows before a time given to the nanosecond are looked for
  wherever in a microsecond the time is.** A table keeps a row's time to
  the microsecond (`timestamp`) beside the time to the nanosecond
  (`timestamp_ns`), and what its files and row groups say of their times
  answers a bound of the microsecond. `timestamp_ns < 1788886165568699904`
  is a bound inside one, as most times read off a row are (a row at a
  whole microsecond gives a bound the table answers as it stands), and
  under `order by timestamp_ns desc limit 25` the reader left the sort
  every row group before that time, where a bound at a whole microsecond
  left it the few that reach the latest rows. It is now the same question
  either way: the files and row groups wholly before the time are counted
  as they are, a row group the time is inside of is read for its rows'
  times and counted for nothing, and each row is still asked the bound to
  the nanosecond. So for a bound at or after a time, for the earliest
  rows, and for both ends of a range. Beside anything else that the table
  does not answer exactly the question is as it was: something asked of
  each row that no index answers, a comparison of another column, a
  certain time (`timestamp_ns = 1788886165568699904`), a phrase or a word
  that the index answers in part, and a span's trace (`trace_id`), which a
  table of spans finds through its files' keys.
  A question with no such sort answers as it did under such a bound, and
  reads one column more of a few row groups. A row group whose last
  microsecond is the bound's own (its first, for a bound at or after a
  time) was taken whole, each of its rows asked the bound. It is now read
  as a row group the time is inside of, for its rows' times as well:
  `timestamp`, beside the columns the question asks for.
  Measured on sixteen processors beside the store, by a reader that keeps
  nothing of the data, on a table of spans: the latest 25 spans of one
  service before a time read off a row, five such times. They were left
  241 to 1,513 row groups and are left 11 to 16, as they are before the
  whole microsecond. Asked alone they took 0.14 to 0.47 s in 1.0.1 and take
  0.12 to 0.40 s, and beside two askers of a long question 13.0 to 13.2 s
  and 12.5 to 13.6 s. With the 32 streams of the entry above and without
  this they took 0.36 to 0.80 s alone and 95 to 115 s beside the long
  questions: the seven to ten row groups the time is inside of had one or
  two of the 32 streams between them, and were read one after another,
  each after a wait for the room the scans share.

- **The latest few rows the indexes chose are found by reading their times
  first.** A question that keeps the few rows with the latest times, or the
  earliest, was planned from what the footers say: a row group or a page
  whose times stop short of a time that enough rows reach is left out. The
  rows of a row group are in the order of other columns, so a page's times
  span most of its row group's and the row groups written together span one
  another's, and the footers left a common word's hundred latest rows of ten
  billion 151 to 193 row groups, three or four of which held them. Where
  the indexes answer all that is asked of a row, the reader now reads the
  times of the rows chosen in the four row groups that end latest as it
  plans the question, that column and no other, and the time the last of
  the rows kept has among them is a bound no footer gives: what stops short
  of it is left out, what goes past it is read for its times in its turn,
  and the scan is given the rows past the bound and, of the rows at it, as
  many as the sort still wants, a stream for each row group that holds one
  up to `--scan-partitions`. Rows at the bound are ties under a sort by the
  table's time, and any of them will do. Under a sort by `timestamp_ns` they
  are not, the table's time counting microseconds: the scan is given every
  one that was read, the row groups that reach the bound and go no further
  unread, and whole a row group read of whose rows at the bound not all
  were held, which is one with more rows at the bound or past it than the
  sort keeps; and it tells them apart itself, under the sort's own word.
  Where those unread and whole row groups are more than 32, the scan has
  no stream for each row group on that account and is given its streams as
  any scan under such a sort is: 32 between the sort's scans where those
  are of more than 48 row groups, so that the sort can pass by the ones it
  has no more use for, and the streams it was planned with where they are
  of no more (4 row groups read and 40 unread at the bound are 44 streams,
  begun together) or where it checks the rows it reads.

  On a machine of sixteen processors, each asked again of a reader that
  keeps nothing of the data and each with the same rows, of three tables of
  ten billion rows of logs: the hundred latest rows that hold a common word
  took 0.33 to 0.34 s and take 0.27 to 0.28 (138 to 148 MiB read in 89 to
  92 requests, and 13 to 17 MiB in 39 to 42); in the last tenth of the
  time, 0.40 to 0.42 s and 0.30 to 0.33 (138 to 148 MiB, and 8 to 12);
  those a prefix chooses 0.32 to 0.35 s and 0.26 to 0.27 (138 to 147 MiB,
  and 10 to 15); those that hold any of three words 0.47 s and 0.37 to 0.39
  (153 to 156 MiB, and 14 to 18); those that hold a phrase 0.34 to 0.35 s
  and 0.32 to 0.34 (160 to 162 MiB, and 26 to 30); and those of one service
  of many 0.32 to 0.33 s and 0.29 to 0.32 (17 MiB in 223 to 228 requests,
  and 4 to 5 MiB in 65 to 75). Asked for the first time of a reader just
  started, the common word's took 0.50 to 0.56 s and take 0.42 to 0.49. Of
  a reader that keeps the data, asked again, the six took 9 to 89 ms and
  take 7 to 68. The thousand latest that hold the common word took 0.35 s
  and take 0.34 (168 MiB read, and 37), and the hundred thousand latest
  1.38 s and 0.43 (1,220 MiB, and 94).

  Reading the times is a round of requests before the scan's own, and as
  many more as it takes to read the row groups that go past the time the
  first give, as many of them a round as the scan has streams
  (`--scan-partitions`) at the most. After each round the bound is found
  again among the rows held, where it was or further on: one round, and at
  the most one more for each such lot of the row groups the footers left.
  The row groups of a round are chosen by the bound as it stood
  before it, and are all read though the first of them may give a time the
  others stop short of. A row group that reaches the bound and goes no
  further is not read for its times; nor, under a sort by the table's time,
  is a page that does so of a row group read after the first round. Of each
  row group read,
  planning holds the times of no more rows than the sort keeps. It is taken
  for a scan left more than 48 row groups, which under such a sort is held
  to 32 streams, reads its row groups one after another on them, and has
  rounds of its own for the times to save. A scan of no more keeps a stream
  for each row group, up to `--scan-partitions`, and with as many asks for
  all its row groups at once: the times save it bytes and no round. The
  mark is the count of row groups whatever the streams are, and a reader
  told fewer streams than such a scan has row groups was not measured. Nor
  is the mark counted as the streams are where a question's time range ends
  inside files. Such a question has two scans, of the row groups its range
  holds whole and of those it ends within: the mark counts the first, whose
  times are the ones read, and the 32 streams are for the two together. With
  thirty row groups of each it is held to 32 streams and has no times read:
  it is planned as it was before, the reason above is not its reason, and
  what the times would save it was not measured. Of a
  billion rows the footers leave the common word's latest rows
  24 row groups of 134 MiB: with the times read first the hundred latest took
  205 ms where they took 235, and read 19 MiB, but the thousand latest took
  286 ms where they took 230, two rounds of times before a scan of 34 MiB
  (with the data kept, 32 ms where they took 45, and 44 where they took 45).
  So a scan of few row groups is left as it is planned, unless the reader is
  told from how many MiB of the pages its rows lie in the times are read
  first for it (`--read-times-from-mib`; 0 reads them for every such
  question), which is for a reader whose bytes cost it more than a round
  does. No times are read where the rows kept lie in more than sixteen of the
  row groups that end latest, as a rare word's do, nor for a sort that keeps
  as many rows as were chosen. `--no-read-times` plans every such question as
  before, and so do `--no-row-group-times` and `--no-page-times`: a reader
  told to read every row group the footers' files hold, or every chosen row
  of the row groups that reach, reads no times first.

  The reading is the question's own: it waits for the room the scans read
  in and at the store's pace as that question's, taking its turns there
  with the other questions' reads as the question's scans do, and its bytes
  are in the question's `read_bytes`. It is counted with the question's
  reads (`row_groups_read_for_times` and `rows_read_for_times` beside
  `row_groups_to_read` in an answer's `stats`; the bytes of the times are
  no part of `bytes_to_read`, which is of the scans the plan keeps), is
  kept as a scan's reads are, and the tasks that read the times are ended
  with the question when its time is over or its asker goes (those tasks
  and no others: what a plan's making has asked of an index or a footer is
  read to its end, as before). What planning holds of the times is counted
  to what the question holds (`--questions-memory-mib`): before a round
  what its row groups may hold while they are read, of each twice the rows
  kept or 64 where that is more, and no more than it has; when a round is
  read, 8 bytes more for each row then held, until the bound is found among
  them; and after it the rows held, 16 bytes a row. A round after the first
  is of no more row groups than may hold 32 MiB so, and of one at the
  least, so a sort that keeps more than half a million rows has its row
  groups' times read one a round. Every row held is counted; what is kept
  beside the rows of each row group read, under a hundred bytes for each,
  is not.
  A read of the times that fails fails the question, as a read of its rows
  does, and the other reads of times made for it are ended as soon as the
  plan's making runs again. What a read of the times holds stays counted to
  its question until its rows are let go, also where the plan's making has
  ended before it, at a read that failed or with the question: a reply that
  waits for what its question held to be back waits for it. The first
  question of a table whose writer has committed since its file list was
  written is planned again at the newer version, as before,
  and its times are read again for that plan. So are those of a long
  question whose plan is made again for the long questions' streams
  (`--long-partitions`, `--long-scan-partitions`): the second reading is of
  no more row groups a round than those streams, and both are counted to
  the question.
  A plan that is asked for and not run reads no row, as before, and so no
  times: `POST /api/v1/explain` and `EXPLAIN` give the plan the footers
  leave, with a line that says which times are read first when the question
  is run (`TimesReadExec: not read for a plan`), and `EXPLAIN ANALYZE`, which
  runs it, the plan it ran by and what was read
  (`TimesReadExec: read when planned`). The line is the scan's own word and
  no step of the plan's: a question that keeps a few rows is one with the
  line over its scan as without it (`planned.keeps_few` in its `stats`), and
  is not made a long question by the bytes its plan may read (`--long-mib`).

  A question with something to ask of each row that no index answers and a
  sort by the time and then by something else are planned as they were. The
  row groups a range of time ends within are not read for their times: the
  scan checks each of their rows against the range, as before, in those of
  them that reach the time the others' rows give.

- **A merged file's sources come to 128 GiB of stored bytes at the most.**
  The targets of a merge are in rows (`--merge-target-rows`,
  `--merge-old-target-rows`), and rows are of any length: of spans that
  carry what a model was asked and said, 7 kB stored and more, forty
  million are one file of hundreds of GiB. A merge now stops short of
  `--merge-max-file-gib` (128; `--max-file-gib` of `siglake compact` and
  `siglake merge`) of its sources' stored bytes, their indexes not
  counted, and a file of half as much or more is left as it is, whatever
  its rows; what a merge is cut short by waits for the next. Who meets
  it: tables whose rows are over about 3.4 kB stored, in their merges of
  old files, and over about 13.7 kB in the merges behind ingest. They
  are left in more, smaller files than the targets in rows ask for.
  Tables of logs, metrics and ordinary traces never meet it, and their
  plans are the ones they were. `siglake_merges_bound_by_bytes` counts
  the merges the bound shaped. `--merge-max-file-gib 0` is no bound, as
  it was. Late rows written again into their days are files of one row
  group, which it does not bound.
- **A question's time is counted from before the reader does anything for
  it, and `begin_ms` says what passed before its own work began.**
  `elapsed_ms` and `plan_ms` of an answer's `stats` were counted from
  after the reader had let go of what the question before it had left
  held, so a count whose asker waited 340 ms said 1.4 ms of itself. Both
  now hold that wait, `begin_ms` says it by itself, and `load_ms` is
  what it was, the reading of the tables' versions. Our own clients
  read `elapsed_ms`, `gets` and `bytes` of the stats by name and hand
  the rest on as it came.
- **A worker does not hold the room for its next batch's text while it
  writes the last.** A column of text kept, when a batch was finished,
  as much room as that batch had filled and an eighth more, so that a
  worker sorting, encoding and indexing a file held the next file's
  columns empty beside it. The room is now taken when the next batch's
  first value comes. A server of sixteen workers that took Hippodrome's
  billion log records at full rate had 20.4 and 20.2 GiB resident at the
  most before and 16.9 and 16.9 after, 18.7 and 18.1 against 15.6 and
  15.3 on average while it was sent to (two loads of each, turn about;
  the most of samples a second apart); with the hard corpus's billion
  28.2 and 27.8 GiB before and 27.4 and 26.4 after. No rate is lower:
  7,303,149 and 7,177,986 records a second before (2,992.8 and 2,941.5
  MiB/s) and 7,367,950 and 7,389,543 after (3,019.4 and 3,028.2) for
  Hippodrome's, 4,059,893 and 3,824,342 before (3,185.6 and 3,000.8)
  and 4,059,636 and 4,086,488 after (3,185.4 and 3,206.5) for the hard
  corpus's, and the tables hold the same rows. The columns of fixed
  width and the lists of the maps still take their room at the finish.
- **A batch of long rows ends a little sooner.** A worker ended a batch once
  its largest column held 1 GiB, and ends it now where all its columns
  together hold seven eighths of that, so that the next request has room.
  A batch of ordinary rows is full by its bytes or its rows before either
  (`--batch-mb`, `--batch-rows`), and its files are what they were; one of
  rows whose text is mostly in several columns may be more files than it
  was. Why it is measured so is under Fixed.

- **A small server's batches and merges go by its memory.** `--batch-mb`, where
  nothing is said, is a seventh of the memory the process may use for each
  worker where that is less than the 512 it was, with three workers counted at
  the least: 438 at 3 GiB a worker, and for one worker or two 146 at 3 GiB, 292
  at 6 and 438 at 9. `--merge-jobs` is one under 5.3 GiB (5,462 MiB), two under
  8, and three from there on, as it was. A server with 10.5 GiB and 3.5 a
  worker is as it was. Four workers in 8 GiB that were sent rows of 900 bytes
  without a pause hold 6.4 GiB at the 292 they get, and were ended after some
  three seconds at 512. Why is under Fixed ("A small server is no longer ended
  once its merges begin").

### Fixed

- **A writer that fell behind the versions upkeep retires no longer
  commits where nobody reads.** A table kept by its own directory,
  without a catalog, gives each of its versions to one writer by the
  version's name: the write is made only where no object has the name.
  Upkeep retires the versions that others have taken the place of
  (`--upkeep-keep-secs`, 32 minutes unless told otherwise), and that
  frees their names. In 1.0.0 and 1.0.1 a writer that had neither
  committed to the table nor read it for longer than that, while
  another writer went on committing, found the name after its own
  version free again and committed there: at a name the table had
  passed long before, under its line of versions, where no reader
  comes. A server acknowledged the rows, let go of its log, and said
  nothing. With more to commit it went on, name after freed name, until
  it came to a name of the table's line and joined the table again
  there: what it had committed on the way was not in the table.

  It takes a table without a catalog and a second program that commits
  to it: a compactor beside the server (`siglake compact --table`),
  which renews its name on the table by a commit a minute whether or
  not there is anything to merge; a second server; or the commands that
  commit to a table, run beside a server (`siglake merge`, `siglake
  pack`, `siglake retention`, and `siglake upkeep` where it drops
  rows). A server that is the table's only writer is not in it. A table
  kept in a catalog never was: there the catalog says which version is
  the table's.

  How long a silence it takes depends on what the server did last.
  Both were run with every time on its default and a compactor beside
  the server:
  - A server started on a table that exists, and sent nothing from its
    start, where the table's newest version holds one snapshot, as it
    does once the table has been merged and tidied: a restart or an
    upgrade in a quiet hour. Such a server commits nothing and reads
    nothing. A server of 1.0.1 was sent its first hundred rows 45
    minutes after its start. It answered 200 and put them at version
    16, a name upkeep had freed five minutes before, under versions 24
    to 61. For the minute until the compactor's next commit the hint
    said 16, and a reader started then answered with the rows; after
    that no reader did, 600 rows of 700, and neither program said a
    word of it.
  - A server that has committed rows takes the snapshots those commits
    superseded out of the metadata once they are 32 minutes old, in a
    commit of its own, and that commit brings it up to the table's
    newest version: sent nothing for 45 minutes after six rounds, this
    release's program before the change lost nothing. From there it
    commits no more. A server of 1.0.1 that was sent nothing for 75
    minutes after six rounds put its next hundred rows at version 48,
    the name after the last it had made, which upkeep had freed five
    minutes before, under versions 53 to 90: 600 rows of 700 again,
    and nothing said. On the defaults that name is freed 70 minutes
    after the last rows: twice the 32, and upkeep's next look.

  With versions kept for three seconds, ten seconds of silence did it.
  A server of 1.0.1 that was then sent twenty rounds, one after
  another, put the first eight at the eight freed names, 8 to 15, met
  the table at 16 and went on in it: it counted 2,600 rows committed
  and the readers answered 1,800, and a few seconds later the
  directory held one line of versions and no sign of the eight. Two
  servers of one table, sent a round each at the same moment after
  such a silence, lost both rounds (this release's program before the
  change): the second went on from what the first had just put at its
  freed name.

  Now a writer of such a table that has been quiet looks before it
  commits. A server, a compactor or a command that has not known the
  version it holds for the table's newest for a minute finds the newest
  first: it reads the name after its own version and the hint, together,
  and then its own version, whole, and where that one is no longer in
  the store as the writer has it, it lists the table's versions and
  reads the highest. A writer knows its version for the newest when it
  opens the table, when a commit of its own has landed, and at each look
  that is sure of it: a compactor's look for what others have committed,
  the asking who keeps the table, and the look after a put that did not
  land. A name is freed when the version that had it is retired, and
  that is once the version after it has stood for as long as versions
  are kept. So where versions are kept for a minute or more, and the
  default is 32, the name after a version that was the newest less than
  a minute ago has not been freed, and a writer left silent that holds a
  version of the table's line comes to the line again without putting
  anything under it: no version of its own lies there for an upkeep to
  read, for a writer as far behind to build on, or for a late delete to
  take. The minute is told by the clock that runs with the program and
  by the clock of the day, whichever says more: the first stands still
  while a machine sleeps, so a server on an instance that was hibernated
  or a virtual machine that was paused looks when it wakes, once its
  clock of the day has been set right: until then neither clock says a
  minute, and the look after the put is what holds its commit. One whose
  clock of the day has gone back looks as well. Both are the writer's
  own, and upkeep tells a version's age by its own clock and the time
  the next version bears: the look is enough where versions are kept for
  a minute and as much more as those clocks differ. A server at rest
  reads nothing for it. The look is made only where there is something
  to commit, old snapshots to take out of the metadata among it.

  After its put a writer reads the version before back, and holds it
  against the document its commit was made from. Versions are retired
  oldest first, so while that version is in the store as the writer has
  it, the name after it was never freed and the commit is the table's.
  That a version is there is not enough, since another writer as far
  behind may have put it at its freed name a moment before: the
  documents are compared. This look holds what the first does not reach:
  versions kept for less than a minute; a writer held up between its
  look and its put for longer than versions are kept less the minute, as
  one cut off from the store in the middle of a commit is; and a version
  retired between the look and the put.

  Where it does not hold, the writer lists the table's versions. Its own
  has landed if it is the newest. It lies at a freed name if the next
  name is free, which the writer reads to know, a listing being pages
  read one after another, or holds a version that says it was made from
  another one ("A version apart", below). Then the writer takes its own
  version away again, finds the newest by a listing, and makes its
  commit on that: the rows, the merged files or the property are in the
  table once, and the log is let go of only then.

  What is left is a version before that left the store after the put and
  not before it: at once, where upkeep is told to keep versions for no
  time, or while the writer was held up. The writer's own version has
  then been built on, and the next name holds a version that says it was
  made from it; or it has been retired in its turn, and is gone while a
  name above it is there, which this release's upkeep does only to a
  version that the next was made from. Nothing is taken away there, nor
  where the next version says nothing of what it was made from. But
  these are signs and not proof ("Not held yet", below), so the writer
  goes on to the table's newest version and asks it. A server's commit
  of rows writes among the table's properties which segments of the
  server's log it holds: the log's entry, `siglake.wal.<log>`. Every
  version made after it bears the same entry, whoever made it and
  whatever snapshots have left the metadata since, until that log's next
  commit writes its own in its place, or a commit of another log takes
  it out as thirty days old by its server's clock (a server of 1.0.0 or
  1.0.1 beside still by the commit's own time). Where the newest
  version's entry is the one this commit wrote, the commit is in the
  table and is not made a second time.

  Where it is not, then as far as the table says the commit is not in
  it, and the version put for it lay at a freed name. The server does
  not make the commit again from there, and takes nothing away. The
  files of the commit lay under a version that an upkeep may have taken
  for an old one, and retired with the files it alone named: those very
  files. So the commit is given up, and the server stops as it does
  wherever it gives one up: the whole program, with every table it
  serves, and as at a kill, so that under `--wal-sync none` what was
  answered and not yet written to the log is lost. It prints `commit failed: version
  16 of the table at … was put for this commit and is not the table's
  newest, and the newest, version 61, does not name the commit's
  segments under siglake.wal.…: the commit is not made again of the same
  files; its rows are in the log, which a server reads again when it
  starts`, and ends. Started again, it reads its log as a server does at
  every start, passes by the segments named in the entry of the version
  it opens, and commits the rest in files of its own: the rows are in
  the table once, but for an older writer beside. It is safe to start
  again but for that, by hand or by whatever starts the server where it
  has ended. The start goes by the version the hint leads to and the
  names after it, and by that version's entry: "Not held yet" says where
  a writer of 1.0.0 or 1.0.1 makes that another version than the table's
  newest. What the server put stays where it lies. Under a version that
  bears its very time, this release's upkeep takes it for that version's
  forerunner and retires it, with the files that nothing else names now;
  anywhere else it is a version apart, and counted ("A version apart",
  below). A server that stops so more than once is one whose puts keep
  landing at freed names, which is to be looked for in how long versions
  are kept against how long its commits are held up, in the table's time
  against its writers' clocks, and in an upkeep of 1.0.0 or 1.0.1
  beside; or one whose log's entry keeps leaving the table, taken out by
  a server of 1.0.0 or 1.0.1 beside or by one whose clock runs thirty
  days ahead, or written over by a second server under its log's name
  ("Not held yet").

  A property, the name of who keeps the table, and an expiry are looked
  for in the newest version and made there if they are not in it. Where
  they are in it, built on while their writer looked, the writer answers
  that it made no change, which is so of its last try and not of the
  table: `siglake retention` prints `"changed": false` and `siglake pack
  --remove` `"removed": false`, a server does not count the expiry, and
  a compactor that gave the table up does not say so in its log. The
  other commits that write no entry leave nothing in the table that says
  no, and are taken for made: a commit of merged files, a compactor's, a
  server's own or `siglake merge`'s; upkeep's drop of rows past their
  keeping and its gathering of settled commits; and a commit of rows by
  a server that keeps no log (`--no-wal`). Whichever it is, the writer
  goes on from the newest version, and the hint and the file lists it
  writes for readers are of that one.

  The entry tells a server's commit after any put that did not land:
  where the name was found taken, or the writer's own version was taken
  away, a commit that the newest version's entry shows is not made
  again, though its snapshot has left the metadata.

  A writer that finds the next name taken and reads on from it holds the
  version it came from against the store in the same way, and so does
  not go on from what another writer as far behind has put there. A
  compactor's look for what others have committed, and its asking who
  keeps the table, find the newest version by the same road where they
  failed before (`version 12 of the table at … is no longer in the
  store`) or went by a version long past.

  For this a writer of such a table must be allowed to list the
  table's `metadata/` in the store and to delete there. Where the
  store refuses either, a commit that comes to need it is not made: it
  is tried again every half second, with a listing each time, and the
  log says so. Nothing is lost by it: the rows stay in the server's
  log, and the server takes more for that table only while it has
  room, until it is allowed.

  In the same runs with the change every row is in the table and its
  versions are one line. With versions kept for three seconds: 700 of
  700 from the server left silent for ten seconds, 2,600 of 2,600 from
  the twenty rounds, both rounds of the two servers. Ten seconds is
  under the minute, so each of those servers put once at a freed name:
  it counted one look after a put that did not hold, one after a walk,
  one version taken back and two listings, and said three lines of it in
  its log. Left silent for 70 seconds, the server looked first: 700 of
  700, one look after a walk and one listing counted, one line said, and
  nothing put at a freed name. With no silence at all a server counted
  nothing and said nothing. With every time on its default, the server
  started silent and sent its first hundred rows 45 minutes after its
  start, and the one sent nothing for 75 minutes after six rounds, each
  looked first: it found the version it held gone, came to the table's
  newest by a listing and committed there. 700 of 700 in each, twenty
  seconds on, two and a half minutes on and after upkeep's next look;
  each counted one look after a walk and one listing, said one line, and
  put nothing at a freed name.

  With versions kept for no time, two servers of one table that commit
  ten times a second and are by turns left silent for ten seconds, and a
  compactor that looks over the store every second: 16,000 rows sent and
  16,000 read, at version 4,395; 116 commits were put at a freed name
  and made again on the newest version. The same with one request in a
  hundred of each server to the store held up for two and a half
  seconds: 16,000 of 16,000 again, 105 commits put at a freed name and
  made again, and nine whose version before left the store while the
  writer looked, found in the table, as its newest version or by their
  entries in it, and left as they were. And with two puts in a hundred
  answered by an error after they were made, besides: 16,000 of 16,000,
  93 and sixteen. No server stopped in any of these.

  Beside an upkeep of 1.0.1 (`siglake upkeep` of that release, a version
  kept three seconds), with every request of the server to the store
  held up for three seconds: a server left silent for some seconds put
  its version right under the table's line, and a pass of the older
  upkeep, made the moment the version was there, retired it with the
  files of its commit. The server found its version gone and a name
  above it, stopped with the line above, and when it was started again
  committed the hundred rows from its log in files of its own: 700 of
  700, and every answer the records'. A build that made the commit again
  of the same files instead was run in the same place: its commit named
  a file that was gone, and 19 of a reader's 21 questions failed (`read
  the footer of data/….parquet`). Left silent for more than a minute
  first, the server looked before its commit and put nothing under the
  line.

  **A version apart.** A writer that is stopped between its put and its
  look leaves its version at the freed name, and so did every commit of
  1.0.0 and 1.0.1 that met the fault. A writer that runs on leaves one
  as well, since nothing is taken away where a version is believed made:
  the put of a server that stopped for it (above), and a merge, a drop
  of rows, a property or an expiry that was believed made and was not. A
  reader and every writer of this release find the table's newest
  version past it, and so does a program that opens the table, unless
  the hint names that very version ("Not held yet", below). Upkeep knows
  one by a gap in the names above it, or, where there is none, by what
  the version above it says: every version says, in the last line of its
  metadata log, when the version it was made from was written, and a
  version at the name below that says another time is not that one. It
  leaves the version where it is and retires the table's old versions
  above it: 1.0.1 retired none at all once there was a gap, and retired
  a version right under the line as an old one, deleting the files only
  it named, which were the rows of the lost commits. The files that only
  such a version names stay with it, and those are the files of the lost
  commits. What it names of the table's own files, as they were when it
  was made, goes as it would have: when the table has merged or dropped
  them and retires the version of its line that last named them. Where a
  writer went from freed name to freed name, the versions of that run
  all stay while a gap lies above them. Where the run reaches up to the
  table's line, they are retired one into the next as old versions are,
  and the last of them stays, which names the files of them all. One
  thing stops that: a version of such a run that has no file list, its
  writer having stopped before it wrote one, and that names a manifest
  or a manifest list the table has deleted since. Upkeep cannot read
  what it names. Its look fails at the version under it at every pass
  (`version … of … names objects that are not in the store`, counted in
  `siglake_upkeep_failures`), and no version from there up is retired
  while that one is in the store.

  How to see one: `siglake_upkeep_versions_apart`, among the figures of
  the program that keeps the table, says how many there were at
  upkeep's last look, and `siglake upkeep` prints `versions_apart`;
  upkeep says at each look `upkeep: 1 of the versions of … lie under a
  gap in their names and are not of the table's line: they are left as
  they are`, or `upkeep: version 23 of … is not the one that version 24
  was made from, and is not of the table's line: it is left as it is`;
  and a listing of `metadata/v*.metadata.json` shows `v16` and then
  `v24` to `v66`. The figure is of that program's last look over the
  table: a program that has stopped keeping a table says what it last
  saw there until it is started again, and a look that falls between a
  writer's put at a freed name and its taking the version away again
  counts that version once. The rows a server acknowledged at those
  commits are in the Parquet files that version names and no version of
  the table's line does, and nowhere else. This release does not put
  them back. One kind is otherwise: the version that a server of this
  release put and then stopped for. Once that server has been started
  again and has committed from its log, that version's rows are in the
  table, and it may be deleted without anything being sent again; its
  number is in the line the server ended with. That holds only where the
  start did commit them: its line `replayed … wal segments (… rows, …
  MiB) in … s` is to be held against what the server had been sent and
  had not committed, and where the start said instead that segments were
  committed before the server stopped (`… wal segments were committed
  before the server stopped: not replayed`) and a writer of 1.0.0 or
  1.0.1 was beside, the start may have let the commit's segments go
  unread (the point of 1.0.0 and 1.0.1 beside, under "Not held yet"):
  that version's files are then the only place the rows are, and it is
  not to be deleted before its rows have been sent again. The version's
  metadata file is a table's metadata like any other, though not all it
  names need still be there: what the table has merged or dropped since
  has gone with the table's old versions.

  From the look at which upkeep counts a version apart, and for as long
  as one lies in the table, it does not look for files that no version
  names, and says so at each look (`upkeep: files no version names are
  not looked for in … while versions lie apart in it`;
  `orphans_not_looked_for` in what `siglake upkeep` prints). That look
  keeps what the oldest version and the newest name, and would take the
  files of any other version apart for nobody's, though their writer may
  be about to commit them again. It is no failure of the look, and
  `siglake_upkeep_failures` does not rise by it: the gauge is what says
  it. A run of versions that a writer of 1.0.0 or 1.0.1 is still making,
  one from the other at freed names right under the table's line, is
  counted only once it is older than versions are kept: until then the
  look is made as ever, for files a day older than the oldest version
  kept. Under such a run the oldest version kept is the run's lowest,
  and the look keeps what that one and the table's newest name: it can
  take a file that versions of the table's line still within their
  keeping name, one a day old that the table merged or dropped within
  that keeping and that the older writer's version never named. So the
  table is whole and its old versions go as ever, but what failed
  uploads and merges leave behind is not cleared, and the versions apart
  and their files stay, until someone acts. Once their rows have been
  sent again or given up, or are in the table by a stopped server's
  start, where that start did commit them from its log and did not let
  them go unread beside an older writer (above), deleting the
  `v….metadata.json` of every version apart lets the look be made again:
  upkeep's lines name each one or the gap they lie under, and the gauge
  says how many are left. Deleting one of a run frees nothing. The files
  only they named, their file lists among them, go at the looks after, a
  day older than the oldest version kept (`--upkeep-orphan-secs`).

  On 1.0.0 and 1.0.1 meanwhile: keep the table in a catalog; or keep
  versions for longer than the longest time a writer of the table goes
  without a commit, a server from its start as well
  (`--upkeep-keep-secs`, on the server and on the compactor); or have
  one program only commit to the table, a server that does its own
  merges.

  Not held yet. Most of the points below begin with a put at a freed
  name by a writer of this release. That now takes what the look before
  a commit does not reach: versions kept for less than a minute and what
  the writers' clocks differ by, a writer held up between that look and
  its put for longer than versions are kept less the minute, or one that
  holds a version which is itself not of the line (the hint, below).

  Where a point says that a commit without an entry is taken for made,
  and it is not in the table: a merge is made again at a later pass, and
  so are a drop of rows and a gathering, and no row is lost or doubled
  by it. The files the first try wrote are left for upkeep's look for
  files that no version names, and that look is not made while the
  version put for them lies in the store ("A version apart"): they wait
  until someone deletes it. The rows of a server without a log are
  acknowledged and in no version. A server started with `--no-wal` is
  not for a table whose versions are kept for less than its commits can
  be held up.
  - A put whose answer is lost, or whose look fails, is made again every
    half second until the store answers. Where the version put and the
    one built on it have both been retired by then, the name is free and
    the put lands a second time, at a freed name. It is taken away, and
    the writer looks for its commit in the newest version. A server's
    commit of rows is found there by its entry and is not made again. A
    commit without one is known only by its snapshot, and where that has
    left the metadata as well, as one does that another took the place
    of longer ago than versions are kept, it is made a second time: the
    rows of a server without a log are in the table twice, or, where a
    merge has taken their files meanwhile and upkeep has deleted them,
    the newest version names files that are gone; and a merge is said to
    have failed (`could not put what it made in its sources' place`)
    though it is in the table. 1.0.0 and 1.0.1 took the second put for
    the commit, and went on from the freed name. Where versions are kept
    for seconds one failed request is what it takes; kept for the 32
    minutes of the default, a writer cut off from the store for that
    long, whose log says `commit of metadata version … failed, and is
    tried again each half second` and then each minute for how long. And
    while the version put a second time lies at its freed name, another
    writer that fell behind at that same version finds it as it was and
    commits after it, whatever it commits.
  - A version at a freed name that another's delete takes away before
    its writer has looked. Upkeep asks a delete again, a second and more
    later, where the store answered it with an error, and the store may
    have made the first all the same; two programs may be at a table's
    upkeep at once, a second pass or `siglake upkeep` by hand; and a
    writer's own delete may be answered with an error and done all the
    same, after the writer has put the version again. The version is
    then gone with names above it, as one retired in its turn is. A
    server's commit of rows is found not to be in the newest version:
    the server stops, and commits the rows from its log when it is
    started again. A commit without an entry is taken for made.
  - A version at a freed name under a version that says, to the
    millisecond, this one's time: the time of the version that first had
    the name. A commit is stamped with its writer's clock, or with one
    millisecond more than the version it was made from where the clock
    says less. So two writers that make their versions from the same one
    within a millisecond stamp the same time, and so do two whose clocks
    are both behind that version's. The first's version is built on and
    retired; the second, held up meanwhile or trying its put again, puts
    at the freed name, finds the next name saying its own time, and
    takes its version for built on. A server's commit of rows is then
    found not to be in the newest version: the server stops, and commits
    the rows from its log when it is started again. A commit without an
    entry is taken for made. Upkeep for its part takes such a version
    for the one that first had the name and retires it as an old
    version, with the files it alone names: the files of a commit that
    is made again from the log, in other files, or of one taken for
    made, which are then in no version and not in the store. In a table
    whose time is ahead of its writers' clocks this is the rule and not
    a chance. Every commit there is stamped one millisecond after the
    last, so a put at a freed name bears the very time the name's first
    version bore, and where the version above that one still stands, it
    is taken for built on. Each such put stops a server with a log,
    which where versions are kept for less than a minute can be every
    few seconds, and a commit without an entry is taken for made. And
    where the version above says nothing of the one it was made from, as
    another program's may, the writer takes nothing away and its commit
    is told as above, and upkeep goes by the two times: a version
    written after the one above it is left, and one written before it is
    taken for its forerunner. Two writers' clocks can make that wrong
    the other way as well: a version of the table's line that says a
    later time than the one made from it is left, and the versions above
    it are retired. A writer that still holds that version then finds it
    in the store as it was, and commits after it at a freed name.
  - A server, a compactor or a command of 1.0.0 or 1.0.1 beside one of
    this release. As a writer it commits as it did: whenever it falls
    behind it puts at freed names, for as long as it runs. This
    release's upkeep leaves those versions and their files, which hold
    its rows, and counts them: one under a gap at once, a run that
    reaches up to the table's line once it is older than versions are
    kept. As the program that runs upkeep it has no rule for a version
    apart, and retires one right under the table's line as an old
    version, with the files it alone names. Where its pass falls between
    a writer's put there and that writer's look, the writer finds its
    version gone and names above it: a server stops, and commits the
    rows from its log when it is started again, in files of its own; a
    commit without an entry is taken for made, its rows acknowledged and
    in no version, as in 1.0.1. Where the writer's look comes while the
    older pass is at its deletes, the writer finds its version there,
    takes it away and makes the commit again of files that the pass has
    deleted: the newest version names files that are gone, and nothing
    in this release mends that ("Moving from 1.0.1" says what such a
    table looks like). And where a writer of 1.0.0 or 1.0.1 as far
    behind reads on from that version in the same moment and builds on
    it, this release's writer finds its own built on: a server's commit
    of rows is not in the newest version, so the server stops, and both
    versions stay apart; a commit without an entry is taken for made.
    What the server's start then does depends on the hint. A start goes
    by the version the hint leads to and the names after it, and by that
    version's entry; and the older writer's version, made from the
    server's, bears the commit's entry. Where the older writer wrote the
    hint, and the server is started again before a writer of the table's
    line has written it, the server opens the older writer's version,
    takes the commit's segments for committed and lets go of them
    unread: the rows are acknowledged and in no version of the table's
    line, as 1.0.0 and 1.0.1 lose them, and the server commits on after
    that version. Started once a writer of the line has written the
    hint, it commits the rows from its log. Each takes a put at a freed
    name by this release's writer, and then the time of that writer's
    look, which is several requests with a listing of the table's
    `metadata/` among them, and longer where the writer is held up
    there. So the program that runs upkeep is moved first, and the
    writers soon after.
  - A store that says of an object that is there that it is not. Said of
    the version before, after a put, it costs a listing and a look at
    the newest version: the writer finds its own the newest, or the next
    one made from it and its commit in the table. What is left takes a
    second thing at the same moment: a listing that leaves out the
    writer's own version while that lies at a freed name is taken for
    its having been retired in its turn. A server's commit of rows is
    then not in the newest version, and the server stops and commits the
    rows from its log when it is started again; a commit without an
    entry is taken for made.
  - A listing of the table's `metadata/` is pages read one after
    another, and what it leaves out proves nothing where the names
    changed between two pages. So the writer reads the next name
    whatever the listing says of it, and lists again where its own
    version is gone and none is above. Three things are left. A version
    at a freed name that a listing shows as the highest of all: the
    table's newest version retired between two pages, which takes
    versions kept for no longer than that, and the version made from it
    at a name the listing had passed, which in a store that lists names
    in order takes a change in the count of their digits (`v100` is
    listed before `v99`). The writer then takes its version for the
    newest and goes on from the freed name: its rows are acknowledged
    and in no version of the table's line, and the hint names that
    version until another writer commits. The same listing misleads a
    writer on its way to the newest version, whose own has gone: it
    takes a version apart under the line for the highest name, and
    commits after it. And a put of the table's line can be taken for one
    at a freed name: the writer's version is in the listing and the next
    name is not, retired between two pages with the writer's own, so
    that it reads as free. The version is counted as taken back though
    it was gone already, and the commit is looked for in the newest
    version: a server's is found there by its entry, and one without an
    entry, whose snapshot has left the metadata, is made a second time.
    A store whose listings lag behind its puts is not one for such a
    table: after three listings without its own version and with none
    above, a writer takes the version away, and it was the table's
    newest.
  - A log's entry can be missing from a newest version that holds the
    commit. It is taken out as thirty days old by a commit of another
    log whose server's clock runs that far ahead of the first's; it is
    taken out by a server of 1.0.0 or 1.0.1 beside, which still goes by
    the commit's own time, at each of its commits where the table's time
    stands thirty days ahead; and it is written over by a second server
    under the same log's name, as one run over a copy of the first's log
    directory is. A server that then finds a put of its own built on, or
    retired in its turn, takes its commit for one that is not in the
    table, stops, and when it is started again commits rows a second
    time that are in the table: the table is whole and has those rows
    twice, and so again at each such stop. Two servers must not share
    one log's name.
  - A program that is started while the hint says a version apart. A
    writer of 1.0.0 or 1.0.1 writes the hint when it has put one, and it
    says so until another writer commits; and a hint that could not be
    written for longer than versions are kept can say a name that has
    been put at again since. The program takes that version for the
    table's newest and commits after it, until it comes to a name of the
    line: the rows it commits there are acknowledged and in no version
    of the table's line, and a server that starts there takes that
    version's entry for its own log's, and lets go unread of the
    segments it names. A writer of this release writes the hint and the
    file lists as of its own version where that has landed, and as of
    the newest version where its own was built on or retired while it
    looked: it writes none for a version that is gone or behind.
  - A reader that stood still for longer than versions are kept looks
    for its own version every thirtieth look and reads the table anew
    when it is gone. It asks whether a version of that name is there,
    not whether it is the one it read.

  What it costs: one request more at each commit of a table without a
  catalog, which reads the whole metadata document of the version
  before. That document grows with the snapshots a table keeps and not
  with its age: 8 kB in the table of the runs above; 91 to 94 kB in the
  newest versions of nine tables of day-long runs that commit every few
  seconds and keep 32 minutes of snapshots (tables in a catalog, whose
  documents are of the same kind). Where index files are attached as
  statistics (`--index-attach statistics`) it grows with the table's
  commits as well: the document lists one for every commit, and lets
  none go. A commit made after a minute in which its writer neither
  committed nor looked costs three requests more, before it: a read of
  the name after the writer's version, which finds nothing there, and
  one of the hint, made together, and then one of the version's own
  document, whole. A server that commits more often never pays them, nor
  does a compactor, whose look for what others have committed, every
  five seconds, counts as such a look. A clock of the day that is set
  forward by a minute, or back by anything, costs the three once. The
  same read as after a commit at each asking who keeps the table, after
  the look for a later version that was made before, which a compactor
  does twice a minute and a server every ten minutes on the defaults,
  whether or not a commit follows; one more where a writer finds
  another's version on its way; one more where it finds its name taken.
  A compactor's look for what others have committed, every five seconds
  unless told otherwise (`--look-secs`), costs no more than it did: it
  reads the document of the version it holds as before, and no longer
  that version's manifest list and aggregates, three requests where
  there were five. The listing is made only where a look did not hold,
  and with it one read of the name after the writer's own, unless its
  own is the newest listed or is gone. `siglake_looks_lost_after_put`,
  `siglake_looks_lost_after_walk`, `siglake_versions_taken_back` and
  `siglake_versions_listed` count those. They stay at nothing while
  versions are kept for longer than any writer of the table goes without
  a commit or a look, as the default is for all but a writer left
  silent: that one counts a look after a walk and a listing at its next
  commit, where its own version had gone, and nothing taken back. Where
  versions are kept for seconds or for no time they rise in ordinary
  work: a look that upkeep overtook is counted, with one look after a
  walk and one listing more for the way to the newest version, where the
  commit is looked for (`version … was built on or retired while it was
  looked at: the newest version says whether its commit is in the
  table`); and a writer one commit behind is behind what upkeep has
  retired. A server's rows are not lost by it, nor committed twice, but
  for what "Not held yet" says, the whole of it. A server that stops for
  a commit put behind and not in the table says so by the line it ends
  with, and is not among these counts. `siglake_versions_taken_back` is
  the one that says a put was made at a freed name. It rises by one as
  well where a writer found its version gone and no name above it, taken
  out of the store by another hand, though nothing was left to take
  away, and where a put of the table's line was taken for one at a freed
  name (the listing, under "Not held yet").
- **A table whose manifest list the store gives short is refused, and
  no longer loses its files.** A manifest list is an Avro container, and
  one that ends exactly where its header ends is read as a whole container
  of no manifests. In 1.0.0 and 1.0.1 a writer that opened a table over such a
  list took it for a table of no files. A compactor started on the table
  took it, which is a commit. The commit kept the snapshot and its
  manifest list as they were; but the file list the compactor wrote of
  the new version named no file, and upkeep went by a version's file
  list: it deleted every data file once the version before had been
  kept its time (`--upkeep-keep-secs`, 32 minutes unless told
  otherwise). In a run of 1.0.1's programs a table of 600 rows in six
  files had none of the six left; the compactor said nothing of it, and
  a reader started afterwards refused the table. A reader that read
  such a list refused it already (one that goes by the version's file
  list does not read it), and a reader deletes nothing.

  Now a writer that opens the table refuses it when the manifests of
  the list do not count the rows its snapshot says the table holds:
  `the manifest list of version 7 of file:///var/lib/siglake/logs lists
  0 rows and its snapshot says 600`. A server or a compactor started on
  the table ends with those words. One that is running already goes on
  trying to read the version, a line a minute, and commits nothing to
  that table until the list reads whole. Upkeep goes by a version's
  file list only where the list counts the rows it says itself and the
  snapshot says, and reads the version's manifests where there is none
  or it does not. So upkeep refuses a short manifest list only there,
  in the same words; beside a file list it believes, it does not read
  the manifest list. Its pass over a table ends at a version it
  refuses: it retires no version from there on, and does not look for
  files no version names, until the table is mended. Nothing is deleted
  in any of this. A table an older compactor had taken lost its files
  to a later upkeep even with its manifest list whole again, by the
  file list that names none; it keeps them now.

  A manifest cut the same way was read as a manifest of no files where
  a writer or upkeep read its files; it is refused there now by the
  length its list records (`the manifest … is 6002 bytes and its
  manifest list says 6649`). In the same run it cost 1.0.1 no rows: a
  compactor and a server go by a version's file list where it has one.
  Not held yet: a gathered manifest is read from the list of its files
  beside it and, where that list is gone or cannot be read, from the
  manifest itself with no look at its length, and upkeep takes what it
  lists. That takes two damaged objects and not one; where a bit of such
  a list is changed and the list can still be read, one is enough ("A
  changed bit in what a table keeps of its files", under "Not in it
  yet").

  Each takes an object that ends at that one byte, which is damage in a
  store and not a write that was cut short: a list or a manifest cut
  anywhere else was and is refused as it is read.
- **An ingest server with 2 GiB of memory a worker is no longer killed by
  the load at full rate that killed 1.0.1's.** What a server keeps for
  its merges costs several times its size in memory (a MiB of
  `--merge-keep-mb` was 2.5 to 6 MiB resident in what was measured), and
  4,096 MiB were kept whatever the memory. With the hard corpus's log
  records sent without pause (822.8 bytes of OTLP a record), a server of
  1.0.1 with eight workers in a container of 16 GiB was killed for
  memory 116 s into the load, and one with four workers in 8 GiB 47 s
  in; this release's program before the change, 60 s and 116 s in and
  34 s and 37 s in.
  What is kept now follows the memory below 32 GiB (see "Moving from
  1.0.1"), and the same shapes hold the whole billion: 2,739,888 records
  a second (2,149.9 MiB/s) with 13.1 GiB resident at the most in 16 GiB,
  and 1,394,510 and 1,391,239 (1,094.2 and 1,091.7 MiB/s) with 6.0 GiB
  in 8 GiB, two loads. The shapes `deploy/k8s` ships, 14 workers in
  48 GiB and 9 in 32, held on 1.0.1 (25.7 and 19.2 GiB at the most) and
  hold as before, with what is kept unchanged (25.6 and 18.0 GiB now).
  A server of 1.0.1 holds the smaller shapes when it is started with
  less kept: with eight workers in 16 GiB `--merge-keep-mb 512` held at
  11.1 GiB and `--merge-keep-mb 1024` at 14.3; with four workers in
  8 GiB `--merge-keep-mb 512` held at 6.6 GiB. The default of 1.0.0 is
  the same by its source, and 1.0.0 was not run. Nothing yet holds the
  workers and the merges of a server together to its memory: 2 GiB a
  worker is tight (22.2 GiB of 24 with twelve workers), and until an
  allowance for all of them comes, in 1.0.3, give an ingest server 3 GiB
  a worker or more ("An ingest server in a small container" in
  docs/running.md). Each of these is one load of a billion records on
  one machine unless it says two; a kill's seconds are counted from the
  load's first request, and "at the most" is the kernel's high-water
  mark for the process.
- **A load of log records with dozens of words of their own each no longer
  has its ingest server killed while it takes them: the server stays up and
  its senders wait, while its merges fall far behind.** A worker builds the
  index of a file's words in a table of the different terms its rows hold,
  and rows with words that no other row has (ids, addresses, hashes, encoded
  bytes) filled it by the row: a worker held 11.8 KiB for each row of 64
  such words it had in hand. With 20 million log records of 64 such words
  each sent without pause (1,197.8 bytes of OTLP a record), a server of
  1.0.1 on its defaults, sixteen workers on a machine of 61.6 GiB, was
  killed for memory 9 s into the load; this release's program before the
  change 11 s in, 5 s in with nine workers in 32 GiB and 7 s in with
  fourteen in 48, and again when it started on its log, before it listened;
  and with 16 such words a record it was killed 26 s in with nine workers in
  32 GiB. A file is now ended where the text of its rows holds
  `--max-file-terms` different terms (4,194,304, a term longer than sixteen
  bytes counting as four; `0` is no bound, and any other value under
  1,048,576 is refused), the rows after them are written as files of their
  own in the same commit, and the worker takes fewer rows a batch while its
  files are cut. What held, each on one machine with the sender: records of
  64 words of sixteen hexadecimal digits, 548,123 to 591,829 a second (626.1
  to 676.0 MiB/s) with 31.8 to 33.4 GiB resident at the most with sixteen
  workers on the machine's memory, four loads, which is about 2 GiB a
  worker; 400,296 and 401,387 a second (457.3 and 458.5 MiB/s) with 17.9 and
  17.7 GiB with nine workers in 32 GiB; 540,359 and 565,061 (617.3 and 645.5
  MiB/s) with 28.1 and 28.3 GiB with fourteen in 48 GiB; of 32 such words,
  1,168,700 a second (728.7 MiB/s) with 26.5 GiB; of 16, with nine workers
  in 32 GiB, 1,523,694 a second (554.8 MiB/s) with 18.86 GiB. A server
  starts on the log of one that was killed so: 7,804,000 records replayed in
  12 s, each in the table.

  A term longer than sixteen bytes holds several times what a shorter one
  does, and so counts as four. Counted as one, as this change first counted
  it, 20 million records of 64 words of 32 hexadecimal digits each (2,221.8
  bytes of OTLP a record) were taken by nine workers in 32 GiB at 185,894 a
  second (393.9 MiB/s) with 28.61 GiB resident at the most, 89% of what the
  server had, in 586 files. Counted as four they were taken at 209,277 a
  second (443.4 MiB/s) with 15.53 GiB (49%), in 2.5 times the files (1,465).
  The files are its cost, and more than their number: a merge asks every
  file it has for each term, so its time for a term grows with the files
  merged (0.33 microseconds for each of the records' own words where 32
  files were merged, 2.08 where 305 were, 5.04 where 749 were), and the
  first merge of the load counted as four, 10.3 million records in 749
  files, took 3,331 s where by the count alone one of 10.2 million records
  in 254 files took 1,147 s; its second merge was not waited for. Records of
  64 words of sixteen digits are counted as they were, and on the program as
  it is now were taken at 406,747 a second (464.6 MiB/s) with 17.7 GiB.

  The bound keeps a server alive and its senders waiting. It does not make
  merges keep up, and the cost is files. A load of the records of 64 words
  is written as a file for every 48,000 of them, and a merged file's index
  is built of every term of its rows on one processor: 974 s for a merged
  file of 11.2 million of them, three at once putting together 32,000
  records a second where 393,000 came in, and a stop waiting for one under
  way (1,013 s, told a minute after a load). Under 25 minutes of such
  records without pause, nine workers in 32 GiB, 392,501 a second (448.4
  MiB/s) were taken and the server was not killed: 21.75 GiB resident at the
  most, requests waiting 4.0 s at the longest, 12,672 files written, and of
  55 merges planned 3 ended by the load's end, which left a table of 11,995
  files. In the hour after it, nothing coming in, 11 more ended and none
  failed, with 41 under way or waiting and 9,552 files. A stop told then
  took 897 s, for the three merges under way (17 ended in all, 8,804 files
  left). A reader counted that table's 588,990,000 rows in 0.09 s, and the
  rows with one word, by the index of words, in 9.18 s (776.8 MB read).

  Rows with fewer words of their own pay in files as well. Eight terms of
  its own a row fill the bound in a batch of 524,288 rows, so rows with
  eight or more (two, where they are longer than sixteen bytes) are cut and
  their workers stay at half the rows that fill it. Against this release's
  program before the change, two loads each, turn about, sixteen workers on
  the machine's memory: with 4 words of its own a record nothing is cut and
  nothing differs (5,982,447 and 5,907,752 records a second against
  6,041,159 and 5,917,814); with 8, 1.9 times the files (341 and 347 against
  181 and 184), the same rate (3,664,695 and 3,726,096 a second against
  3,628,305 and 3,760,161), 26.3 GiB at the most where it held 34.6 to 34.9,
  and merges that ended within 21 s of it; with 16, 3 times the files (300
  and 296 against 98 and 100), 5 to 7% more a second (2,114,480 and
  2,099,592 against 1,980,237 and 2,008,621), 24.1 to 26.2 GiB where it held
  46.7 to 48.9 of the machine's 61.6, and merges that ended 49 to 121 s
  later (182 and 240 s after the load's first request against 119 and 133
  s), with the same five or six files left. Hippodrome's billion and the
  hard corpus's cut no file and are taken as fast as before, and a tenth of
  each on the program as it is now cut none either (6,519,981 records a
  second against 6,456,119 before the change for Hippodrome's, 4,084,501
  against 3,989,574 for the hard corpus's, one load each).

  What the flag does not bound: `--index inverted` and `all`, the filter of a
  file's terms (`term-bloom` in `--index`, which the default list does not
  hold) where the file has several row groups, the values of attributes and
  of fields, the files that a fold makes of late rows (a worker's own file
  of a batch's late rows is bounded as its others are), and what a merge
  holds; none of the first four was loaded with such rows. Not measured
  either: a server under such a load for longer than 25 minutes, and what a
  reader makes of a table of thousands of such files beyond the one count
  and the one word above. Every load here but those said to count a long
  term as four was run on this change as it was first made, a term counted
  as one and no floor under the bound. But for the one load of words of 32
  hexadecimal digits counted as one, which the weighing was made for, their
  rows have no term longer than sixteen bytes, and the program as it is now
  cuts such rows where that one did. The server says that it cut a file once
  each time it opens the table, at the first it cuts, and
  `siglake_files_cut_by_terms` counts them ("Rows whose words are mostly
  their own" in docs/running.md).

- **A reader without tokens answers no question that a web page has a
  browser send it.** In 1.0.0 and 1.0.1 a reader without tokens took a
  POST of `/api/v1/sql` from whoever reached its address, whatever its
  `Origin`, the name it was asked under and its content type, and a
  browser sends a page's POST of plain text to another site without
  asking ahead. So a page of any site, open in a browser that could
  reach such a reader, had it run a question the page wrote, and read
  nothing of the answer; and a page under a name it had pointed at the
  reader's address, which is to the browser the reader's own site, read
  the rows, the names of the tables and what the reader says of itself.
  Now such a reader refuses a request that bears an `Origin` it was not
  told of, at every address, and where it listens on loopback only, or
  once a name is listed, a request under a name it does not know:
  `--allow`, under New, with what is still open. A reader with tokens
  was not open so: a page has no token.
- **A server takes a request at a gRPC address only where it says that
  it is gRPC.** In 1.0.0 and 1.0.1 a page of any site, open in a browser
  that could reach a server without tokens, could post rows to it
  through a gRPC address
  (`/opentelemetry.proto.collector.logs.v1.LogsService/Export` and the
  two for traces and metrics). The server took a POST there by its
  address alone, over HTTP/1.1 as over HTTP/2 and whatever its content
  type, and a browser sends a page's POST of plain bytes to another
  site without asking ahead. The page read nothing back; rows that were
  well formed were taken, into the server's own table or the default
  workspace's. Now a request there is taken only where its content type
  begins `application/grpc`, which every gRPC client sends, and which a
  browser does not send for a page without asking ahead, an asking the
  server answers 404. Any other is refused with 415, as plain HTTP,
  before its token, its body or what its workspace may send is looked
  at, and is counted as refused. A server with tokens was not open so:
  a page has no token. The addresses of OTLP over HTTP were not either:
  they take protobuf and JSON alone, neither of which a browser sends
  to another site unasked.
- **A server has its allocator give back for a POST that bears no
  `Origin`, and for nothing else.** In 1.0.0 and 1.0.1 a server started
  to be looked into (`SIGLAKE_HEAP_COUNT`, `SIGLAKE_HEAP_SITES`), with
  tokens or without, answered `GET /heap/collect` by having its
  allocator give back what it held free; and a browser makes a GET of
  any address a page names (an image's, a frame's) without asking,
  whatever site the page is of. A page open in a browser that could
  reach such a server could have it do so as often as the page asked,
  and read nothing. Now the address takes a POST alone, and none that
  bears an `Origin`, as a page's POST does; any other request there is
  answered 404, as one for no address of the server's. A server that
  was not started to be looked into has no such address, as before.
- **A reader sends each part of a reply when it is written.** A reader did
  not set `TCP_NODELAY` on the connections it accepts. A server's ingest
  threads set it on each connection handed to them and the client sets it on
  its own; the compactor's small listener, which answers `/metrics`,
  `/stats` and `/healthz`, does not, and is as it was. So a small part of a
  reply written while the part before it was not yet acknowledged waited in
  the kernel for that acknowledgement, and an asker's kernel that has
  nothing to send puts its own off for tens of milliseconds. Two kinds of
  asker waited for it. One that keeps a connection and asks again on it at
  once, or within some tens of milliseconds, as a proxy before a reader does
  and `curl` given two addresses: the end of every reply sent in parts
  (lines of JSON, CSV, an Arrow stream) came some 50 ms after its first
  part, and a row that came while the part before it was not yet
  acknowledged waited for that, as long as the asker put it off and no
  longer. And one that asks over HTTP/2, as `curl --http2-prior-knowledge`
  does (`curl` speaks HTTP/1.1 to a reader unless it is told so): the first
  reply on each connection came some 50 ms late whatever its form, a whole
  JSON answer and an MCP call among them. Now the reader sets the option,
  and neither waits.

  What was measured, and where: on Linux (a kernel of the 6.18 line), on one
  machine of sixteen Arm processors with the asker and the reader both on
  it, over loopback, a reader without the option and one with it asked the
  same things turn about. Every figure of this entry is of that machine. On
  a kept connection asked again at once, one row in parts ended 50 ms after
  it was asked for without the option and 0.12 ms with it, and 200,000 rows
  as lines 48 ms and 3.3 ms; `curl`'s second transfer of that one row on a
  connection 46 ms and 0.14 ms; over HTTP/2 the first reply of a connection
  47 to 55 ms and 0.23 to 0.30 ms. Of eight rows that came 16 ms apart on a
  kept connection, the second came 58 to 83 ms after the request without the
  option, with the two after it, and 33 to 40 ms after it with the option;
  rows further apart than an asker puts its acknowledgement off are not
  held, by what the kernel does, and none such were tried. Nothing waited
  either way on a connection of its own for each request over HTTP/1.1,
  which is how the `siglake` client asks; on a kept connection asked again
  100 ms later; or for a reply sent whole over HTTP/1.1, as a JSON answer,
  `/readyz` and an MCP answer of 10 KiB are. An MCP answer of 592 KiB, which
  the reader hands over in pieces of 64 KiB, did not wait over HTTP/1.1
  either: 1.3 to 1.4 ms with the option and without.

  What the option costs is segments, where a reply is many small writes: the
  kernel no longer puts them together. At the segment size of a network
  (1,448 bytes, set on the asker's sockets, still on one machine): a reply
  of 200 parts of one row each, 4 KiB as lines and 50 KiB as an Arrow
  stream, went out in 82 to 201 segments where it had gone in 8 to 86, and
  ended 23.4 to 23.7 ms after it was asked for, where without the option it
  had ended after 23.3 ms on a connection of its own over HTTP/1.1 and after
  70 ms on a kept one and over HTTP/2; 200 parts of 100 rows each went in
  nothing to 10% more segments (190 to 387 without, 201 to 392 with); 20,000
  rows found in a table (4 to 6 MB) went in as many over HTTP/1.1 and 2 to
  4% more over HTTP/2, and ended 4 to 11 ms after they were asked for, as
  soon as without the option to within 3%, or 42 and 49 ms sooner where the
  reader without it had waited; and the largest answers tried (2,000,000
  rows, and 100,000 rows of a table, 100 to 150 MB each as lines, as CSV and
  as an Arrow stream) in as many over HTTP/1.1, to one segment in 70,000 and
  more, and 2 to 5% more over HTTP/2, which sends a reply as frames of 16
  KiB, each a write of its own. Those largest took as long with the option
  as without, within what their turns differ by, or less, but for one: the
  2,000,000 rows as lines took 2 to 3% longer in every turn (93 ms against
  91), over HTTP/1.1, where they went in the same segments, as over HTTP/2.
  The two readers are two builds, and what of that is the option's was not
  told apart. The largest answers took between 9% less and 4% more of the
  reader's processors, with no direction to it. At loopback's own segment
  size (65,483 bytes) the same replies show far more, and that is
  loopback's: a frame of 16 KiB is a segment there where four had been one,
  so a large reply over HTTP/2 goes in three to four times the segments, and
  the 200 parts of one row in up to 33 times. Nothing was measured across a
  network, over TLS, or on a reader with other questions at work: an asker
  far from its reader has that path's own times, and one whose system puts
  acknowledgements off for longer, or not at all, waited longer, or not at
  all.
- **A reader goes on when a connection cannot be taken.** In 1.0.0 and 1.0.1
  the first connection that could not be taken ended the reader: the error
  left what takes its connections, the program ended with it, and the
  answers under way were cut, without the wait a reader told to end gives
  them. A process with no file descriptor left (`EMFILE`) is the likely
  cause, which a reader with many connections open under a low `ulimit -n`
  comes to, and which is over when one of them closes. Now the reader tells
  its log what went wrong and tries again. What that is worth goes by the
  want, which is the whole process's and not the listener's: an answer under
  way that needs no new descriptor goes on; a question that must open a file
  or a connection to the store fails for the same want; and new connections,
  a health check's and a scrape's among them, wait in the system's queue,
  neither refused nor answered, for as long as the connections that hold the
  descriptors stay open. A check of liveness made over a new connection sees
  it so, by its own time running out. Before, the program ended, and one
  that was started again had its descriptors back, having cut the answers
  that were under way. Where the error is one that the next try meets again
  at once (no descriptor left to the process or to the system, no buffer, no
  memory: `EMFILE`, `ENFILE`, `ENOBUFS`, `ENOMEM`; the connection goes on
  waiting to be taken) it waits 100 ms before each next try, so that it does
  not do that alone on one of its threads. After any other error it takes
  the next at once, unless the try before failed as well: whatever goes
  wrong twice running is waited after, so that no error the reader does not
  know for a lasting one can have it try without end and without a wait. Its
  log is told once in ten seconds at the most, and not once for each try,
  with how many tries failed since it was last told: that count comes with
  the next such line, however much later, and nothing is said when
  connections are taken again. The test of it starts the program with room
  for 64 descriptors and opens 128 connections to it: the reader says once
  that it cannot take a connection, is there a second later having had next
  to nothing of a processor (it waits between its tries), and answers a new
  connection when those are closed. Every connection of a reader is now
  taken by one function, which sets `TCP_NODELAY` on it as well, and the
  listener is out of reach of the rest of the reader.
- **An upload in parts that will not be ended is given up in the store.** A
  store keeps the parts of an upload that is neither ended nor given up, in
  no listing of the bucket's objects and charged for, until a rule of the
  bucket clears them. Three
  ways left such parts behind. A file of rows, a manifest or a merge of
  files held in memory that was sent in parts and had one of them refused
  let go of that upload as it was, and began another. A merge of old files
  under way when its server or its compactor was told to stop was left with
  its process. And whatever was cancelled in the middle of sending left its
  upload where it stood. Now each is given up: at the failure of a part,
  and by a task of its own when what was sending it is let go of. The
  parts of it that are on their way are let arrive first, for 10 s at the
  most: S3 may keep a part that reaches it after its upload was given up,
  and the upload with it. What was sending it waits for the giving up 10 s at
  the most, its parts and the store's answer together, and goes on; the
  giving up goes on by itself. One failure is not held to those 10 s: the
  last part of an upload, where it is short of a whole part, is sent as
  the upload is ended, and where that part or the ending fails the
  store's client gives the upload up itself. What was sending it then
  waits for the store's answer for as long as the client allows a
  request, and where the store does not take the giving up either, it is
  told that refusal in place of the failure. The refusal is then what is
  judged as well: whether the store pushed back, and the way a merge
  failed, are read from it and not from the failure before it. An ending
  the store did not answer, whose giving up it then answers with a 404,
  puts nothing in turns, and counts for its merge as the way "no such
  object" among the five alike. A server or compactor that
  stops ends its merges of old files where they are: it waits up to 20 s
  for them to end, and then up to 20 s for what they were sending to be
  given up, a server for each table as it closes it and a compactor once,
  as it ends. A table that a server closes while it goes on waits so for
  its own uploads and for no other table's, says how many it leaves where
  the 20 s were not enough, and waits for nothing where it has none. A
  server that does not merge waits so as well, for a file of rows it was
  giving up as the table was closed; and a request that names a table
  being closed waits behind that too, as it did on a server that merges.
  An
  upload whose sender goes while it is being ended is ended by itself. A
  command
  that ends by itself waits those 20 s too, failed or not: `siglake merge`
  lets go of its other merges at the first that fails, and ended under what
  they were giving up. A process
  that is killed still leaves its uploads behind, and so does a part that
  lands after its upload was given up: a bucket wants its rule
  for unfinished uploads all the same (see "What a compactor holds" in
  [running.md](docs/running.md)). In 1.0.0 and 1.0.1.
- **A merge that fails waits by itself, and longer each time.** After a
  merge had failed no merge of its table began for a while, half a minute
  at the most, and then the same merge was made again: one merge that
  could not go through, for a file of its sources that was not there or a
  part the store would not take, held up every other merge of its table
  for as long as it failed, and read its sources again every half minute.
  Now the wait is the merge's own: half a second after it first fails,
  twice as long after each time more, five minutes at the most, and the
  table's other merges go on meanwhile, in a server and in a compactor,
  of fresh commits, of old files and of late rows. Each failure's line in
  the log says what failed, how many times running and when it is tried
  next, and after five failures in the same way that it will not go
  through until what it fails for is mended. Nothing is given up for
  good. A merge whose files the table did not take because another writer
  had taken one of its commits is said to be that, and not to be tried
  again, each such merge of those that went to the table together; and
  once the wait of a merge that failed is over and no merge is
  made of its commits any more, nothing of it waits or is owed.
  `siglake_merges_waiting_after_failure` (and
  `merges_waiting_after_failure` in the
  statistics) is how many merges wait so, and `siglake loadgen
  --wait-merged` takes a table with one for a table not yet at rest. A
  compactor's report names each merge that had failed and not gone
  through when it stopped (`merges_owed`) and says how many of them still
  waited (`merges_waiting_after_failure`). One told to stop when it has
  nothing to do (`--until-idle-secs`, for a measurement) takes a merge
  that waits so for work it has, however long the wait; once every such
  merge has failed five times running in the same way it stops all the
  same, with a status that is not zero. A store that pushes back (it has
  too much, fails on its own side or gives no answer) is one way, so one
  that does so through five tries running of every merge owed ends such a
  compactor too; a request the store refuses for itself is another, by
  its kind, and the report says of each merge which it was (`way`). A
  compactor that no longer keeps its table plans nothing and owes
  nothing: the commits of those merges are left to whoever plans them
  next. So are those of a merge that fails once its compactor no longer
  keeps the table, of which the log says that it is not tried again
  here. It says the same, where it said "tried again", of a merge that
  fails as a compactor hands its table to another, as a compactor that
  is stopping finishes what it has under way, or as a server closes the
  table; a compactor's report still names such a merge as owed. Its
  cost: merges that failed while a store was away begin again up to five
  minutes after it is back, where it was half a minute. In 1.0.0 and
  1.0.1.
- **What a merge made again in the largest parts holds is counted.** A
  merged file that comes to more than its 10,000 parts hold is made again
  in parts of 524 MiB, and its merge then holds 2.1 GiB where its plan
  had counted 160 MiB: the merges of old files begun beside it were
  planned as if it held the less. No plan can say which merge will be
  made again, so the merge counts what more it holds when it is, for as
  long as it lasts, with what the merges of old files need together: no
  other merge of old files of that server or compactor begins that does
  not fit beside it. Those already under way are not stopped. In 1.0.1.
- **A store that says it has no conditional write is said to have none.** A
  table with no catalog gives each of its versions to one writer by a
  write the store makes only where no object has the name yet
  (`If-None-Match: *`). In a store that answers 501 to that, a server
  ended with the store's own words, which named neither the write nor
  what to do. It now says that the store has no such write, that a table
  kept by its own directory cannot be written there, and that a catalog
  (`SIGLAKE_CATALOG`) or a store with the write is the way. A store that
  takes the write without holding to its condition is still not told
  from one that does: how to try one is under "What it needs" in
  [running.md](docs/running.md).
- **Uploads to a store that pushes back take turns.** A server tries an
  upload again until it is stored, each upload by itself, on top of what
  the store's client sends again: with thirty-two under way and a store
  refusing for having too much, thirty-two were sent again each time.
  Once the client has given up on a request that the store refused for
  having too much or failed on its own side (429, 408, a 5xx other than
  501 and 505, or S3's refusal of an upload's ending inside a 200), or
  that got no answer (no connection, none in time, or one cut off, an
  answer that breaks off as it is read among them), the
  uploads to that bucket now go one at a time, 200 ms after the last that
  was pushed back and twice as long after each one more, five seconds at
  the most, until one tried in its turn goes through; then they go on
  together. An upload begun before the store pushed back that goes
  through afterwards ends nothing: a store that has too much takes some
  of what it is sent at once. Files of rows and the files of a commit
  alike. A request the store calls wrong (400) or does not have (501,
  505), or refuses for a condition, a permission or a missing object,
  puts nothing in turns; nor does a refusal inside a 200 under another
  code than the two the store's client looks for there (InternalError,
  SlowDown), which it cannot read as the answer and ends with as a
  request refused. While the store takes what it is sent nothing
  waits; after it has pushed back, an upload waits for the try before it.

- **One server to a log's directory.** Nothing stopped a second server
  from starting on the `--wal-dir` of one that ran: it read the first's
  open segments back as an earlier run's and committed their rows a second
  time, and deleted files the first still wrote to, whose requests, once
  acknowledged, were then nowhere if the first was killed before their
  commit. A server now takes a hold on the directory before it reads
  anything in it and keeps it until it ends, and a second server ends at
  once, saying that another server holds the log, where, and by which
  process. The hold is a lock of the kernel's, on the directory itself
  and on a file `held` in it, and goes with the process however it ends,
  so a start after a kill finds nothing to clear, and a `held` deleted
  under a running server lets no second one in. What it
  is on a file system that machines share is in docs/running.md,
  "Stopping and starting again".
- **A start reads its log through, says what is damaged in it, and loses
  nothing more than the damage.** A start read each file of the log up to
  the first bytes that were no whole request and took them for the torn
  end a stopped server leaves, whatever lay after them: a file with one
  byte changed in its middle was replayed up to there in silence, and the
  requests after it, acknowledged, went with the commit of the ones
  before; and a file with one request in it, which a quiet thread's file
  has, was deleted where one bit of that request had changed. A file is
  now read through. What a stopped server leaves at a file's end is a
  request cut short, and a loss of power can leave two things more:
  bytes the file system set aside and never wrote, which the start asks
  the file system for, and a length without its bytes, nothing from the
  last whole request to the file's end inside one block of the file
  system. Those three are torn ends. Bytes that are no whole request
  with a whole request after them, bytes at a file's end that are none
  of the three, and a request whole by its checksum that does not read
  back as one, are damage. So is the beginning of a request that reaches
  past the file's end where a whole request lies after it: one bit
  changed in a request's length leaves that, with every request after it
  acknowledged, and so does a kill in the middle of writing a request
  whose bytes hold what reads as a whole request, which its sender can
  bring about; the start says both. At damage the start keeps the file as it found it under
  `damaged` in `--wal-dir` (a second name for the file, or a copy; a
  server never deletes a file it has kept), replays every request it can
  read, those after the damage too, and says for each file which bytes it
  left out, that a request in them may have been acknowledged and is not
  in the table, and where the file is kept. New on `/metrics`:
  `siglake_wal_damaged_files` and `siglake_wal_damaged_bytes` since the
  server started, and `siglake_wal_damaged_kept_bytes`, what is kept
  under `damaged`, which stays above nothing over every start until the
  files are cleared away. It goes on because stopping brings nothing
  back, and a server that does not start takes nothing while its
  senders' queues fill and drop. `--wal-stop-at-damage` has the start end
  at the first damaged file instead, with nothing of that file replayed
  and the file left as it was found, and a table whose log is found
  damaged later not opened, while the other tables' logs are read: for
  where a row missing unnoticed is the greater harm. A torn end is left
  out as before, and the start now says how many files ended in one of
  each kind and in how many bytes, and how many files held no whole
  request and no damage and were deleted, which it did without a word.
  The keys kept beside the log for a file that is let go of are those of
  the requests that read back, and of no others. The requests found
  after damage are held to what a server takes in one request, and those
  of one file together to what a server lets a file come to, in what a
  start decompresses of them, refused or replayed, and not only in what
  it keeps; what would pass that is left out and said. What a start says
  of one file is held to a size: eight of a kind each by its own words,
  and those after them in a count. What a request's
  bytes can and cannot make a start do, what a start cannot tell (a
  length changed in the last request of a file, or in one behind which
  the start finds no request by looking, and a disk
  that loses a write it had said was done), what the look for requests
  after damage costs and where a long request cut short can use that up,
  what was measured of a loss
  of power on ext4 and on XFS, and what a file system that cannot be
  asked means for `--wal-stop-at-damage`, are in docs/running.md, "A log
  that is damaged". `scripts/log_guard_check.sh` asks both mends of the
  program.
- **A table opened after its log could not be read to the end has no row
  twice.** Where a file of a named table's log could not be read as the
  table was opened (a disk that gives an error), the files read before it
  had been handed on and were committed behind the failed opening, and
  the next request that named the table read them from the log a second
  time: their rows were in the table twice. The opening now ends only
  when what it handed on is committed.
- **A table that cannot be opened is not tried anew each second, and does
  not hold the others back.** A server that started while the catalog was
  away looks each second, once it is back, for the tables with rows left
  in the log, and opens them. A table that could not be opened was tried
  at every look, and each look took no further table once one had
  failed, so the others were opened a few at a look. A look now goes on
  to every other table, in the order of their names, and a table that
  could not be opened is left alone before it is tried again, twice as
  long after each look that fails for a reason of the table's own and up
  to half a minute; a look that fails because the catalog was away or the
  store did not answer does not lengthen the wait. The server is not
  ready while one is not open, as before, and no longer says it is while
  a request is opening a table that has rows left in the log, or while
  such a table is being closed for want of requests. The look is made
  each second until the server is ready, also after one that found every
  table open: a table that was closed meanwhile, where the close failed
  with the catalog away, is opened again before the server is ready. And
  a server that is not ready says each reason for it that is not the one
  it last said, a line a minute at the most in the end, where it said
  its first reason only: one that waited for the catalog and then found
  a table's log damaged, told to stop at damage, stayed unready with no
  word of why. Where several tables cannot be opened, each for a reason
  of its own, each is said in a line of its own, when it first fails and
  when its reason changes, where the line named the first only; and one
  reason is said and kept in 4 KiB at the most and on one line, whatever
  a store answered with.
- **A directory of the log that cannot be listed is not taken for one
  that holds nothing.** The look at the tables with rows left in the log
  took every failure to list the directory of their logs, or a table's
  own, for a directory without a log: a server that could not list them
  (no permission, an error of the volume, too many open files) said it
  was ready with rows left in the log, and a start began as if there
  were none. The rows stayed in the log, and were late: read when a
  request named their table, or at a later start. Only a directory that
  is not there holds nothing now. Any other failure fails the look,
  which says which directory and why: the server is not ready and lists
  again a second later, and a start ends there. The line that says why
  a server is not ready names the first such table and says how many
  more there are. The reading of what a log has left, at a start and
  when a table is opened, goes by the same rule: it took a directory of
  the log that it could not look at for one that is not there, and
  passed over the directory of an ingest thread likewise.
- **The name of a log is not replaced where it cannot be read.** In
  1.0.0 and 1.0.1 a start, or the opening of a table, that could not
  read the file `log-name` of the log made a new name and wrote it over
  the old one. The name is what a commit says under which segments of
  the log are in the table, so under a new one the server read again
  the segments that were committed and still in the log, and their rows
  were in the table twice. That took both of two things. The file of a
  committed segment was still in the log when the server stopped: the
  server was stopped, by a kill or a loss of power, between a commit
  and the deletion of that commit's segment files; or the file had
  stayed after its commit, because its deletion had failed, or the sync
  of its directory after that, or because what its requests are
  remembered by could not be kept beside the log. And at the next start
  the `log-name` was there, did not read (an error of the volume, bytes
  that are no text) and could be written; or it read as something that
  was not the name (zero bytes where the name was, a name cut short),
  which was taken for the name and nothing written. No row was lost by
  it. The requests the server remembered were not known under the other
  name either, and one that was sent again was taken a second time. Now
  such a start ends, or the table is not opened, with an error that
  names the file: a name is 32 characters of lower-case hexadecimal,
  and what a file holds that is not one is not read as one. A name is
  made only where the file is not there, or holds nothing in a log
  without segments, where the server says a line that it did; and it
  is written beside the file and renamed into its place, so that the
  file is not there or holds a name whole. "The name of a log" in
  docs/running.md says how a server stopped by this is started again
  without reading anything twice.
- **The kind of a table's log is not taken for the server's own where
  it cannot be read.** The log of a table says which kind of telemetry
  its requests are, in a file `kind`, for a table that is not made. In
  1.0.0 and 1.0.1 a file that did not read, or named no kind, was taken
  for one that is not there, and the log for one of the server's own
  kind. That took three things together: rows in the log of a table
  that is not made; a `kind` there that did not read, or named no kind;
  and a table of another kind than the server's own. The first is
  narrow, so this is true of the code of those releases and seldom met:
  opening a table makes it, before a row is in its log, and a first
  request and a stop leave a table that is made. The table's metadata
  has to be gone at a later opening while its log was kept, which is a
  table that was dropped, or a server started on a kept log with
  another root or another catalog. Then the table was made for the
  server's own kind, and the requests in the log were read into it as
  requests of that kind. No error was said: the table had rows that
  were not what was sent (three rows of logs for three spans where it
  was tried; what such rows keep of the spans was not looked into), and
  the file of the log was let go of, so that the requests were nowhere
  as they were sent. The same came about by a request. One of another
  kind than the rows in such a log, which named the table before a look
  had opened it (as in a server that started while the catalog was
  away), made the table for its own kind, had the log read as that, and
  wrote its kind over what the log said. Now the `kind` of its log says
  what such a table is made as, for a look and for a request: a request
  of another kind is refused as one of the wrong kind for the table,
  and where the `kind` cannot be read, or names none, the table is not
  opened, with an error that names the file. A table that is made says
  what it is, as before, and a `kind` that is not there is still the
  kind of whoever opens the table.
- **A server starts on a `--wal-dir` that holds the log of a table named
  `wal`.** The directory of such a table's log, `tables/<namespace>.wal`,
  was taken for a file of the server's own log, and the start ended with
  "Is a directory".
- **A request is read back from the log however large it decompresses.**
  A start read a logged request back only if it decompressed to 1 GiB or
  less, whatever the server that took it had been told. It takes three
  things together, and the defaults cannot reach it, since a server takes
  256 MiB decompressed at the most unless told otherwise: a server told
  more than 1024 with `--max-decompressed-mb` (or, for a request sent
  plain, with `--max-body-mb`), a request that decompresses to more than
  1 GiB, and a kill before that request's segment was committed. The start
  after it then read the segment's file up to that request and no
  further, without a word: the request and every acknowledged request
  after it in the file were not replayed. A start has no bound of its own
  now for a request that the file's requests lead to one after another:
  it was taken within the bound its server was told, and is read back by
  a server told less. Only a request found after damage in its file is
  held to a bound, the greater of this server's limits and 1 GiB, since
  nothing but its own bytes says that a server took it ("A log that is
  damaged" in docs/running.md).
- **An asker that stopped reading its answer could keep every question's
  scans waiting.** A row group that waits for room is passed by none, so
  that one that needs much is not kept waiting by many that need little.
  Where the room it waited for was held by questions whose askers had
  stopped taking rows, it was never given back, and no question's scan
  read anything until those ended or ran out of time. Now, when nothing
  has been given back for half a second while such a row group waits, the
  room held is taken to be stuck until it is given back, and the row
  groups there is room for are read meanwhile. A row group that only its
  own question can give room to waits for that question and is in no
  other's way.
- **A question asked the moment another was given up for memory is not
  given up for what that one held.** A reader told its asker that a
  question needed more memory than questions may hold (507) while the
  question's tasks were still at work: they held what it had held, and
  took more, until each was ended, which was when it next came to a thread
  and for the tasks that fed it only after that. With tens of GiB held
  that was seconds, and a question that arrived in them could be given up
  in its turn, as could the next after it. Now the reply to a question
  given up for memory, or that failed for any reason but its time, waits
  until what the question held has been given back: no later than the
  question's own time, and 30 s at the most. The wait holds for what a
  step of the plan was asking for as the reader let go, and for a step
  that holds nothing and may yet take without asking. It does not hold
  for a task of which no step is registered when every other has ended:
  what its steps ask for is refused, which on a reader with a most is
  all they can do, and what one takes without asking on a reader with
  no most is counted as on its way back for as long as the reader keeps
  count of the question: 30 s from the let-go, and past that while it
  holds something or a step of it is registered
  ([which steps take so, and the one that is past that count](docs/sql-endpoint.md#what-a-question-may-take)).
  It is told why as it was
  found, also where that wait ran to the end of its time, and until it is
  told it holds its place among the questions answered at once
  (`--max-questions`), and one told at the end of its time until its work
  has ended, as a question out of its time does: a failed question's place
  was free at once before, so where many fail together while they hold
  much, one more may be told to come back (503). A question begun again
  because its table had moved on waits the same way before it begins
  again, within its own time. And a question the reader has let go of,
  however it ended, is refused whatever memory it asks for from that
  moment: so that on a reader with a most, which writes nothing to a disk,
  the steps of its plan take no more and give up: most where they next
  ask, a sort when it has sorted the rows it has in hand, and the step
  that hands rows from thread to thread when the steps that take its rows
  are gone. On a reader with no most (`--questions-memory-mib 0`), whose
  questions may write to a disk, a step that is refused so may write there
  instead until its tasks have ended, whatever comes to it in that time,
  and the files go with the question ([which steps do what, and what was
  measured](docs/sql-endpoint.md#what-a-question-may-take): one case of
  five wrote, in four of its ten runs, 28 to 89 MiB, which is what was
  seen and not a bound). A question out of time is still told so at once,
  one whose asker has gone has no reply, and an answer cut at its most
  rows is not kept from its asker: what those hold is given back in the
  seconds after, and a question that arrives in those seconds may still be
  given up for it. On a machine of sixteen processors, a question
  given up at 30 GiB and one of
  two seconds asked the moment its reply arrived: the second was given up
  in 16 of 40 before and in none of 40 now, and the first's reply comes
  0.9 s (0.4 to 1.8) later; after a question out of its time or whose
  asker went with over 28 GiB held, in 17 of 80 before and in none of 80
  now. The same was so at the mark of the reader's whole memory
  (`--memory-full-mib`), past which a reader gives up what asks for
  memory: what a failed question held is its allocator's before it is
  the system's again, and the reader stayed past the mark for seconds
  after the reply. Now a reader past that mark when a question is to be
  told that it was given up or failed has its allocator hand back the
  room it holds that was freed whole first, one asking at a time and
  none until a second after the last ended, and the reply waits for
  that within the question's own time.
  On the same machine, a question given up at a mark of 19.5 GiB and one
  of two seconds asked the moment its reply arrived: the second was
  given up by the mark in 9 of 40 before and in none of 40 now, and
  where the reader was past the mark the first's reply comes 0.4 s (0.2
  to 0.5) later, 0.6 s (0.4 to 0.7) where 31.5 GiB were handed back.
  That was with one asker: what an asking costs the questions at work
  at the time, and a reader that gives up many questions a second, are
  not measured. An
  answer is not held for it: what is asked in the seconds after an
  answer that left the reader past the mark may still be given up by
  it, and that reply has the allocator asked; a reader left alone
  hands the memory on by a thread of its own (below)
  ([what a reader holds](docs/running.md#what-a-reader-holds)).
  A question given up for memory is counted so (`_out_of_memory`)
  when the reader knows it, also where its asker goes before the reply. In
  1.0.0 and 1.0.1. `/metrics` says what is on its way back and what waited
  for it (`siglake_query_questions_memory_returning_bytes`,
  `_replies_waited`, `_waited_s`, `_not_back`).
- **`siglake pack` gathers from an index file whose directory is longer
  than what it reads first.** To gather a table's term pack the command
  reads the end of each index file, its last megabyte or its last part in
  128 where that is more, and takes the index's directory from there.
  Where a directory began before what was read the command failed ("the
  index directory of ... is longer than what was read"), and with it the
  pack of the whole table: one such file was enough. A directory outgrows
  a megabyte in an index of some millions of rows of many different words.
  A table of a billion rows has two such among its 27 files, of 6.3 and
  6.0 million rows: their index files of 115 MB and 110 MB end in
  directories of 1.3 MB and 1.2 MB, and no pack of that table could be
  gathered from all its files. Now the part of the directory that is
  missing is asked for in one more request, that part and no more, and the
  file is gathered from like any other. What a file's footer says of where
  its index lies, and the index's trailer of where its directory lies, is
  held to the file's size as the table has it before anything is read by
  it: a file that says more is refused by name. A reader was not touched
  by this: it has always read what it lacked of a directory. In 1.0.0 and
  1.0.1. The way round there is `--min-rows` set above the rows of the
  largest such file: the pack is then gathered from the files of more rows
  alone, and a reader asks every other file itself. It is a way round only
  where at least `--min-files` files of more rows remain, 8 unless told
  otherwise: with fewer the command gathers no pack and takes away one
  named before, and with none it fails ("no file of ... has ... rows or
  more and an index") and a pack named before stays named. Where the files
  at fault are the table's largest those versions have no way round.
- **A question does not wait for what the question before it took.** A
  question may read more of the files' metadata than the reader keeps
  between questions (`--metadata-cache-mb`): a trace asked for by its id
  reads the footer of every file that holds a span of it. What was past
  the allowance was let go of when the next question began, whoever
  asked it and of whatever table, and the freeing was that question's
  wait: after a trace found in 970 files, with 1.76 GB of footers to
  let go of, the count asked next waited 200 to 340 ms and said 1.4 ms
  of itself, and askers that began together waited together. It is now
  let go of when the question that took it ends, however it ends
  (answered, failed, out of time, let go of by its asker, its rows left
  half read), on a thread that answers nobody, and so is what the
  making of a plan took that was asked for and not run. The caches of
  footers and of index directories, and what is held of the packs'
  directories, are locked while entries are taken out of them and not
  while those are freed, so a question that begins meanwhile, or a
  scan that asks for a footer, waits for neither. Where the reader
  lets go of a footer as a scan reads it, and the footer had no packed
  form yet when what is held was counted, it is let go of altogether:
  its packed form, landing meanwhile, was kept and not counted. A
  reader told to keep nothing between questions
  (`--keep-no-data`, `--metadata-cache-mb 0`) lets go as each question
  begins as well, as it did, so that a question finds nothing of what
  the one before it held: that is within the question's time now, and
  `begin_ms` says it. The making of a plan asked for begins so there
  as well, which it did not: it lets go of all the reader is not to
  keep, under whatever else is under way, and waits for a letting go
  that is under way. In 1.0.0 and 1.0.1.
- **Nor, after a pause, for the memory that question freed.** The
  allocator hands memory on to the system about a second after it was
  freed, on whichever thread next frees through it. In a reader left
  alone that was the next question's thread: after the trace above, the
  count asked two seconds later still took 37 to 84 ms, `begin_ms`
  saying 35 to 82 of them, and until it was asked the reader held 5.0
  to 5.8 GiB. For three seconds after a question ends a thread of the
  reader's own (`give-back`) now gives the allocator that occasion a
  hundred times a second, asking for no more than has come due: the
  count takes 2 ms, and the reader holds 3.0 to 3.1 GiB two seconds
  after the trace. A question asked in the seconds after a heavy one
  can still wait for the allocator's own handing on, with that thread
  as without it, because its own thread frees memory and may come to
  what is due first: of counts asked every 10 ms for four seconds after
  that trace about 0.3 per cent waited over 20 ms either way (22 of
  7,101 with the thread, 28 of 7,102 without), the longest about a
  tenth of a second (111 ms with it, 77 ms without). A reader left
  alone after a sort that left it with 32.4 to 34.5 GiB holds under
  2 GiB a second after the answer, in nine rounds of nine; without the
  thread it held all of it 3 s after and, in one round, 31.5 GiB until
  its next question a minute later. An answer sent whole is freed when
  it has been sent: where that is more than two seconds after the last
  question's end, what it held comes due after the thread has gone to
  rest. The reader asks its allocator on one thread at a time, so that
  the asking a failed reply makes past the mark of the reader's whole
  memory waits for that thread's turn, where it would have passed the
  allocator's room over had it come while the thread went through it.
  That changed nothing that was measured, and the two were not seen to
  meet: with the thread giving, 48 such askings handed back 1.6 GiB or
  more each with the rule, and 46 did without it
  ([what a reader holds](docs/running.md#what-a-reader-holds)).
- **A merge goes through where the terms of the file it makes take more than
  4 GiB of dictionary.** The index of a merged file is one row group, and
  the writer kept the place of each dictionary block within its row group in
  32 bits. A merge whose index came to more than 4 GiB of dictionary blocks,
  counted as stored with the rows their terms share, failed ("the dictionary
  of one row group takes more than four gigabytes") and was tried again from
  its beginning for as long as its sources stood, by a server and by a
  compactor alike: half a second after it first failed, twice as long after
  each time more, half a minute at the most. A compactor told to stop when it
  is idle (`--until-idle-secs`) could stop within one of those waits: its
  log had a line for each failure and its report counted them
  (`merge_failures`), but nothing at its stopping said that a merge was
  left, and its status was zero. No row was lost and every question was
  answered:
  the files it would have put together stayed as they were, and were asked
  one by one. It takes rows with many words that no other row has. Of
  made-up rows with 16 such words each (173 bytes of dictionary a row) the
  merge of 45 million rows of old files failed, and with 64 each the first
  merge behind ingest did, at 7.5 million rows, so that such a table was
  never merged at all. Logs and spans as we have them take about 3 bytes a
  row and were far from it. The place is now kept in 64 bits. A directory
  writes it as a number of any length and every reader since 1.0.0 takes it
  into 64 bits, so nothing of the format changes: a file merged past 4 GiB
  of dictionary is read by 1.0.0 and 1.0.1 as by this release, and an index
  that could be written before is written byte for byte as it was. A
  compactor of 1.0.0 or 1.0.1 reads such a file rightly as a source and then
  refuses the file it would make of it, as before: where compactors of those
  releases still run beside this one, they still fail on such a table. In
  1.0.0 and 1.0.1.

  One bound of the kind remains, and it is the format's: what one index
  holds of one word's positions. The next entry is about it.
- **A table of long texts is merged again: a merge whose index would hold
  more than 4 GiB of one word's positions is refused before its work, and
  its table's merges are held to fewer bytes for it.** The positions of one
  word in one index come to 4 GiB at the most before compression, a number
  for each time the word stands in a row (of one to three bytes in rows of
  fewer than a million words), and a reader of any release takes their
  length in 32 bits: that bound is the format's, and it stays. A merge whose
  file would have held more of one word failed where its index came to the
  word ("the positions of one term take more than four gigabytes"), its rows
  read and written once more for nothing, and was tried again from its
  beginning as any merge that failed was: for as long as its sources stood,
  by a server and by a compactor alike, half a minute apart at the most; and
  whatever was planned of those files afterwards met the same word. So a
  table of rows that each hold a long text stopped being merged where its
  files came to that much of one word. Whole conversations sent as one
  record each, a hundred thousand bytes of JSON at the median, came to it at
  about 860,000 rows, 4.7 GB stored: the word was the `n` of the line breaks
  that JSON escapes, five thousand bytes of positions a row. Sent at 200
  MiB/s to a server on its defaults, the first merge to fail came 17 minutes
  in, of ten files and 1.6 million rows, and it failed each time it was
  tried again. No row was lost and every question was answered: the files
  stayed as they were and were asked one by one, which costs a reader its
  requests for each of them. Logs and spans as we have them are far from it:
  in a file of 59 million rows the bound is 72 bytes a row for one word.

  What a merged index would hold of each word is now known before the
  merge's work. A row group's directory lists every term whose positions
  it stores on their own, with their length before compression; positions
  are stored on their own from 512 bytes; and a merged term's positions
  are its sources', one after another. So what the sources' directories
  list of a word, and 512 bytes for each of their row groups, is never
  less than the merged index would hold of it. A merge past the bound by
  that is refused before a row is read or anything is sent, and one of
  files still in memory before their rows are put together. The refusal
  is no failure and nothing waits for it: the server or the compactor
  holds that table's merges to fewer stored bytes from then on, as
  `--merge-max-file-gib` holds them (to the refused merge's bytes, by the
  part of the word's positions that an index holds, less an eighth, and
  to 1 GiB at the least), and the plan that follows puts the same files
  together in parts. A merge begun beside it and refused once the bound
  is under its files' bytes is no failure either. It says so in its log;
  `siglake_merges_refused_for_positions` counts the refusals, and
  `siglake_merge_tables_bound_for_positions` and
  `siglake_merge_bound_for_positions_bytes` say how many tables are held
  so and to how many bytes together (a table's own is in the log's line
  and, of a compactor, `max_file_bytes_for_positions` in its report).

  No refusal lowers a bound under 1 GiB, since what a bound leaves as it
  is is left for good, and by the commit: a commit with a file of half
  the bound or more, or whose files pass the bound together, is settled
  whole, settled commits are gathered, and no merge takes a file of a
  gathered manifest again, whatever bound comes after. At 1 GiB a file
  alone in its commit is left from 512 MiB up; in a commit of several,
  which a batch of ingest is, each file is left whatever its size where
  one of them is of 512 MiB or they pass 1 GiB together. So a table
  whose rows carry four times as much of one word for a stored byte as
  the conversations above is not merged in ever smaller parts: its
  merge fails until an operator acts. It is refused
  before its work each time, which costs its files' footers and their
  indexes' directories (an index of 4 MiB or less is read whole) and no
  row. It waits by itself as any merge that fails in this release:
  half a second, twice as long after each time more, five minutes at
  the most, with a line in the log for each try, which says the
  `--merge-max-file-gib` reckoned for that merge. A server goes on
  trying it for as long as it runs; a compactor told to stop when it is
  idle stops with it owed after five failures in the same way, with a
  status that is not zero; and `siglake loadgen --wait-merged` does not
  take such a table for one at rest. Given that figure or less by hand,
  the table's merges are planned within it, with what such a bound
  leaves as it is, and one refused within it fails in the same way. The
  bound itself is not kept: it is one process's, for as long as it has
  the table open, and is found again at the merges of files left for it
  alone and not yet gathered, each of which is refused before
  a row is read. `siglake merge` holds nothing between its runs, and one
  that is refused ends with the `--max-file-gib` to give it, which is
  reckoned from that merge and under which a later run may be refused in
  its turn. Its price, and setting it by hand, are under
  [settings that matter](docs/running.md#settings-that-matter). Nothing of
  the format changes and no file is written differently. In 1.0.0 and
  1.0.1.
- **The autoscaler of the `tables` component is made in the namespace
  of the compactors it scales.** `deploy/k8s/components/tables` adds a
  `HorizontalPodAutoscaler` for the compactors and named no namespace
  for it. The base names `siglake` for its own objects only, so under
  an overlay that names none, as `overlays/single-node` does, the
  autoscaler was rendered without a namespace and was made in whatever
  namespace the command applied to: anywhere but `siglake` it found no
  Deployment to scale. Under `overlays/aws`, which names the namespace
  for everything, it was right. It names `siglake` itself now. Shown by
  rendering the manifests both ways, not on a cluster. In 1.0.0 and
  1.0.1.
- **A short request that is very large once it is written out no longer ends
  the server, then and at every start.** What a resource, a scope or a
  metric says once in a request is in every row under it, and a server
  looked at no more than the request's own bytes and its rows. In 1.0.0 and
  1.0.1 anyone who might send to a server could end it with one request,
  and keep it from starting: the request was answered 200 and was in the
  log, so each start ended on it too, and the requests logged beside it, of
  any sender, were not stored until someone took the file away. Each of
  these did it:
  - 2.1 MB, a service's name of 4,096 bytes over 1,048,576 empty log
    records: the names are 4 GiB, a column counts its bytes in 32 bits, and
    the process ended by a fault of memory. So it was in all four kinds of
    table, by a service's name, a scope's, a metric's name, unit or
    description, and in the events table by any attribute of a resource.
  - 49 KB under gzip, one attribute of 50 MB over 20,000 empty records; or
    two requests at once, of any two senders, with one of 5 MB each over
    3,000. A batch keeps what a resource or a scope says once; its file did
    so only up to 8 MiB of different values (`--dictionary-page-mib`), and
    wrote every row's in full from there: a terabyte, of which the server
    held as much as there was.
  - 243 KB under gzip, a resource of 125,000,000 attributes that say nothing:
    19 GB for each row under it.

  And in the events table one of 10 MB of fields that no resource has, over
  a million records, was gone through again for each record: it held a worker
  for minutes, and nothing beside it was committed.

  A batch is now ended before a row its columns may have no room for, at 1 GiB
  of them or 256 MiB more than was sent where that is less, and the request
  goes on in further files of the same commit; ordinary rows come to about
  what was sent, and their batches are what they were. The first request above
  is taken, and a log that holds it is replayed. The server says so once and
  counts the files (`siglake_files_cut_by_bytes`). **Who was hit**, by a text
  said once that is no attribute (a service's or a scope's name or version, a
  schema's address, a metric's name, unit or description): what counts is its
  length times the rows it stands over. With one worker in 3 GiB 1.0.1 took
  0.8 GB of it, 200 bytes over a million rows among them, and was ended by 1.5
  GB, from 1,600 bytes over 943,718 rows to 51,200 bytes over 29,491, and
  again at both starts. This release held 1.2 GiB with each of them, over a
  part of a request's rows or over all, and started on the logs that 1.0.1
  had left. **Refused with 413 before it is logged** is a request whose rows
  repeat more than 128 GiB of what is said once for them: 128 KiB over a
  million rows, 50 MB over 2,700. Attributes of a resource or a scope that
  come to more than 16 KiB together are counted so too, though a batch keeps
  them once: whoever reads the file goes through them in every row. 1.0.0 and
  1.0.1 took and stored some of these: an attribute of 200 KiB over a million
  rows is refused now. The refusal says which limit it was and what is
  allowed. A start replays what an earlier release left
  in its log but for a request past that or with a row of 2 GiB: it is said
  with its rows, counted as damage, its file kept under `damaged/`, and every
  other request is replayed (`--wal-stop-at-damage` stops there instead).
  **Behind a full batch of ordinary rows** such a request needs less: one
  worker in 3 GiB with half a gigabyte of plain log records in its log, then a
  scope's name of 9 MiB over 1,300, or a megabyte, was ended at every start.
  1.0.1 was so with 48 GiB too. A worker lets go of a batch's rows as they
  arrived once it has them in order, asks what a long one freed back from the
  allocator, and all of a server's have no more than 4 GiB of files on their
  way to the store, or an eighth of the memory (**`--max-uploads-mb`, new**).
  The plain batch by itself held 2.2 GiB so where it held 2.8, and the worst of
  these 2.6. A batch is smaller too now where a worker has less than 3.5 GiB or
  the server less than 10.5 (`--batch-mb`): one worker in 3 GiB holds 1.4 with
  its own, and 1.7 at the most with one of these behind it. **A text said once
  of more than 8 MiB is still written out in every row** of its files: a
  request of 9 MiB, a name of random letters over 1,300 rows, is 44 files and
  7.7 GB in the store. What bounds that is the 128 GiB a request may repeat.
  **Two such requests of two services** ended a server in 3 GiB before their
  commit, at every start, and each start left some 14 GB of files that no table
  names: a file's footer says how many rows each service has, and a copy of the
  name was held for each of the files. A column whose different values are more
  than 1 MiB together in a file is left out of its counts now, as one with more
  than 1,024 of them is, and a question that would go by them reads that file.
  So it is in a merged file and in the table's own counts, which bound the
  values by their number alone before. **Not bounded yet** is what the requests
  under way come to together before they are in the log: one worker in 3 GiB
  took two at once of 256 MiB decompressed and was ended by four, and 1.0.0 and
  1.0.1 bound it no more. `--max-decompressed-mb` is what bounds it until then
  ("A request that is more than one file" in docs/running.md).
- **A row larger than a worker has memory for is refused.** One row is not
  cut in two, a text takes a worker up to seventeen times its length, and an
  empty link or exemplar is two bytes of a request and some fifty of a row.
  In 1.0.0 and 1.0.1 anyone who might send could end a server of one worker
  in 3 GiB with a span's name of 190 MB, which is 870 kB under gzip, and again
  at every start on its log, or with one span of twenty million empty links,
  175 kB. A request with a row of more than 128 MiB is refused whole (413), all
  the row's columns counted together with what its resource, its scope and its
  metric say. **`--max-row-mb` is new**: a server that has more memory and is
  sent larger rows is to be told so, up to 2,032. Nothing else is asked of a
  long request: one of 60 MB of ordinary spans is no longer measured before it
  is answered.
- **A resource of very many attributes no longer holds a worker for a
  minute.** Which of a row's entries under one key counts was told by setting
  each beside every one before it. In 1.0.0 and 1.0.1 a resource of 30,000
  attributes, half a megabyte, took a worker up to 68 s, and three times as
  many nine times as long; what else came to that worker waited. So did a
  scope's and those of a data point. It takes 0.2 s now, and 100,000 take 0.6.
- **Long text that many rows say is read, and merged.** What a resource or a
  scope says once is once in a file, and whoever reads the file has it in
  every row again. A question, a merge and a fold of late rows read 8,192
  rows at a time, and where so many held more than 2 GiB of one column they
  failed (`index overflow decoding byte array`). In 1.0.0 and 1.0.1 anyone
  who might send to a server could make rows so that no question reads that
  column of the table, by any filter that comes to their file:
  - with one request, an attribute of 7 MB over 50,000 records, which is
    7 KB under gzip and was stored;
  - with three of a kilobyte, a service's name of 1 MB over 1,000 records
    each. They were read at first. The server's own merge put them together
    within a minute, and from then on they were not.

  The merge of such files failed as a question did, holding 5.6 GB while it
  tried, and was tried again after half a second, a second and so on up to
  every five minutes, and at every start; what other senders sent beside them
  stayed unmerged with them. Now each reads as few rows at a time as a column
  can hold. A file says how many in its footer; one of an earlier release does
  not, and is read by what its pages hold. A merge puts small row groups
  together only as far as their rows can be read so, and copies the others as
  they are, up to 1,024 small ones a file: what is more goes to further files,
  and one that has half as many or more is merged no more. **Nothing has
  to be done about files that are there**: this release reads them, and
  merges them. Files without such rows are read as they were, and a table
  without them has the row groups it had. What is left: an answer's rows in
  one order are put together once they are found, and where those hold more
  than 2 GiB of one column (the latest 300 with 7 MB each) the question is
  refused for memory (507), in words that say what to ask for instead. And a
  join that picks nothing but the long rows of a file an earlier release
  wrote, where they stand apart over several of its pages, may still need
  more memory than a question has, and is refused.
- **A long attribute of each of many pods takes half the disk until its files
  are merged, and ends no server.** A file kept the different values of a
  column up to 8 MiB in a row group and wrote the rest in every row, in 1.0.0
  and 1.0.1 as well. Fleets whose pods say what Kubernetes senders mostly put
  on them (17 attributes, some 450 bytes a pod) were not harmed by it: up to
  200,000 pods their files were as large as files without that limit, and up to
  a fifth larger in one set. The cost was for one long value a pod beside
  those, such as a command line with its class path. Of 10,000 pods, 100,000
  rows a second, files were a third to a half larger with 4,000 bytes a pod and
  took a quarter more of the processors, and with 8,000 twice as large and two
  thirds more; and what the server merged of the files of 2,000 such pods was
  larger than the files were, 1.3 and 1.9 times. Only long values that have
  little in common did worse, with nobody meaning harm: 1,000 pods with 10,000
  random bytes each sent 320 MB in 20 s and had 7 to 12 GB of files made of it;
  200 with 65,536 each had the server ended for memory at 48 GB within 40 s,
  and 200 with 200,000 had its merge do it. What the rows of a batch say four
  times or more on average is now once in each row group of its file, and a row
  group ends where such values come to 8 MiB, or to up to four times that where
  the rows say too little again within it. The 10,000 pods are 38 and 39 bytes
  a row with 4,000 and 8,000 bytes each, where they were 60 and 87, and 50,000
  with 8,000 are 61 for 127. A merge and a fold still write in full what is
  past 8 MiB, so this is saved until a file is merged, and what is merged is as
  large as 1.0.1 has it, to 2%, or smaller: a merged file may still be larger
  than the files it was made of. A merge copies row groups whose rows are long
  together: the last pods above merge to 20 MB at 0.22 GiB, where 4.6 GB were
  made at 14.1. **What it costs** is more row groups until then: some 190 for a
  million rows whose every row carries a long value of tens of thousands of
  kinds. The latest rows of one such pod came at 60% of the rate under 16 and
  64 askers, and a word over all pods at a quarter; the latest rows of all pods
  came twenty times as fast. ("A request that is more than one file" in
  docs/running.md has the table.) Where rows say it fewer times the file is as
  it was.
  A reader has such values in memory whole before the first row of a row
  group, and counts them to what its scans hold.
- **Late rows that are long are folded within the room there is, or left.** A
  fold writes late rows out in full on the scratch disk, and what a request
  says once is there once for each of its rows: 782 kB of a request, one
  value of a megabyte over 104,600 late rows, came to 104 GB. Of 48 such
  requests 1.0.1 made no fold: one worker in 3 GiB was ended by it at every
  start, and a server in 16 GiB was ended by it once and failed at it from then
  on. Now the folds of a process put by no more than they have room for
  (**`--merge-fold-room-mib`, new**: 8 GiB, half of the disk or an eighth of
  the memory, whichever is least where it applies), and where that is little a
  day has more files until they are merged. Late rows that come to more than 64
  GiB in full, or eight times the room, and to more than 64 times what they are
  stored, stay in the files they are in, with the ordinary rows of those files:
  the server says so once a start and counts them (`siglake_folds_left`,
  `siglake_fold_rows_left`). Questions read them there. Ten million late rows
  of an ordinary kind are folded in a pod of 3 GiB in 30 s with 0.4 GB of its
  memory for scratch. Five million over a hundred days are 203 files there
  until they are merged, where room for all of them makes 100 (295 MB for 287);
  a question about one day took no longer of two files than of one. A fold that
  fails takes the files it had stored away with it. "Rows that come late" in
  docs/running.md says how to have what was left folded. **On a server of less
  than 10.5 GiB a day's files are smaller**, a twenty-first of the memory each
  in place of 512 MiB (146 MiB at 3 GiB), which late rows of over some 580
  bytes come to: six million of a thousand random letters over nineteen days
  were 68 files where larger ones are 19, put together by 21 merges in place of
  2, and the table was at rest after 111 to 135 s in place of 86. One worker in
  3 GiB held 1.5 GiB in that fold, and 1.9 with rows taken in at full pace
  beside it.
- **A small server is no longer ended once its merges begin.** Three merges ran
  at once whatever the memory, a fold of late rows beside them, and beside
  those the worker's full batch. A server of one worker that was sent log
  records of 900 bytes without a pause was ended by the kernel. 1.0.1 was,
  within a minute, on one processor at 3, 4, 6 and 8 GiB, and on four at 3 (at
  8 it held 7.0): what it kept for its merges by itself was too much ("An
  ingest server with 2 GiB of memory a worker", above), and once that follows
  the memory there was still no room for three merges in 3 GiB. (A server of
  1.0.1 with one table of such records can be started with `--merge-keep-mb 0
  --batch-mb 128`: it took twenty million of them four times, three in 3 GiB
  and one in 4, and held 1.6 at the most on one processor and 2.0 on four; with
  either flag alone it was ended.) Now **`--merge-jobs` is one under 5.3 GiB of
  memory (5,462 MiB) and two under 8**, and with one the merges of fresh files,
  those of old files and the folds of late rows, of every table of the server,
  take turns. A batch of a server of one worker or two ends sooner under 10.5
  GiB: at 146 MiB in 3 GiB, 292 in 6 and 438 in 9 (`--batch-mb`). That server
  held 1.8 GiB of its 3 at the most over twenty million such records with its
  disk kept busy by another program, in four loads, and 2.6 to 3.0 with batches
  of 438 MiB. One that took logs, spans and data points of 940 random letters
  at once held 2.4 at the most in six loads, started again on a full log after
  each, where 1.0.1 was ended both times. And one that took ten million late
  rows of long words among 105 million others, was killed and started again
  held 2.5. Every row was in its table once. What it costs: no less of the rate
  was seen with one merge at a time (124,717 rows a second for 116,802 with
  three, one load of each; 5 to 21 of some 47 files waited at the last commit
  in three loads, for 8 of 51 in the one with three merges, and 3 or 4 files
  were left within 34 s either way), but fresh files wait while a long fold
  runs. The smaller batches make two to two and a half times the files until
  they are merged. The rate of those records was the same (113,004 a second for
  114,463, the mean of four loads each by turns); that of rows of 940 random
  letters or 940 bytes of words was a tenth less (130,162 for 143,972 and
  93,582 for 102,943, three loads of each); and rows under some 290 bytes make
  the same files as before. `--merge-jobs` and `--batch-mb` are taken as they
  are said: `--batch-mb 512` gives the larger batches back.
- **Rows that are long words, no two alike, are merged in half the memory.** An
  index's directory holds the first word of each of its blocks. That is little
  for ordinary words, and 700 MB for ten million rows that each say one string
  of a thousand letters (tokens, encoded data, long hashes). A merge held it
  three times while it ran, and wrote the new one beside them into a buffer
  that doubled as it grew: 3.9 to 4.0 GiB at its end, at 4, 5 and 6 GiB alike,
  and a server in 3 GiB was ended there, and again at every start. 1.0.0 and
  1.0.1 hold the directories so too, and could not make a file of over 4 GiB of
  such words at all: the merge failed and was tried again for good. It is 1.8
  to 2.2 GiB now, the file is the same, and what the merge held goes back to
  the system as it ends, where a server at rest stood at 3.9 GiB after it.
  Smaller merges of such rows take less too: twelve of them 1.4 GiB, one after
  another, where they took 2.9. **Not bounded yet**: a merge holds the first
  words of its sources' blocks and of its own at once, and those are as long as
  the words are, not as the memory allows ("Rows whose words are mostly their
  own" in docs/running.md).
- **A server of `--shape events` starts with nothing else said.** The default
  indexes and the default order of rows are of the tables with a column for
  each field, and the events table has none. In 1.0.0 and 1.0.1 a server told
  no others answered its first requests and ended at their file, and again at
  every start. It has defaults it can write now, and one that is told what
  its table cannot have does not start. The table such a server left has no
  rows and says it has the indexes of the others: this release writes down
  anew what it has and goes on with the log, so what was answered is stored.
  A table with rows is not changed so: a server that asks for other indexes
  than it has does not start on it, and is given a new `--sink` for its log.
  **The events table is deprecated**: a table of logs is what to use in its
  place. Where resources say much its files at ingest are more and
  smaller than they were (41 for 6 of three million rows in one load) and come
  to the same row groups once merged.
- **A question that is a long chain is answered or refused, where it ended the
  reader; one kind still can end it.** That one is under "Not in it yet", with
  what holds a reader for long. In 1.0.0 and 1.0.1 anyone who might ask at all
  could end a reader with one question of 2 KB, and every other asker's
  question with it. `select 1+1+...+1` of a thousand terms, a thousand
  comparisons joined by `or`, seven hundred by `and`, or some hundreds of
  `union`s, joins or `with`s one upon another are a tree as deep as they are
  long, and the parser and the planner go down it by calling themselves: a
  thread's stack ended there, and the process with it. The same was so of a
  type nested in the text given to `arrow_cast`, of 20,000 `explain`s one after
  another, and of the command line's `siglake-query sql`. In both releases a
  short question could also hold a processor for minutes or for hours, or take
  all the memory there was: some twenty `with`s that each say the column of the
  one before twice, and a filter on the last, which is planned with every
  column written out as what it stands for; `position(` in `position(` forty
  times, which the parser reads twice as often for each; and a long expression
  that rows are sorted or grouped by where one column beside it is known to be
  made of another, which is gone through again for each of its operators: a
  `group by` of 300 columns added up took 11 s, and ten times that for twice as
  many. So could a struct, a list or a map of one column twice, put into
  another so some twenty times, whether anything asked for it or not, and in a
  statement the reader does not answer at all; `with`s that stand in one
  another, each of which the planner reads twice as often as the one around it,
  on the thread that answers every other question; `with`s that each join the
  one before to itself; and a text put to itself so. Neither the end of
  `timeout_ms` nor the asker's leaving ended any of these. A question is now
  looked at four times: before it is parsed, before a plan is made of it,
  before the plan is optimized and after. More than 2,000 operators over one
  another in one expression, as it is written or once its columns are written
  out, 500 `select`s, joins, listed tables, windows and set operations over one
  another, 120 aggregates or windows over all rows over one another, 5,000
  `with`s or some 16 in one another is refused (400, kind `question`), and so
  is an `explain` of an `explain`, what has some 17 `position(` in one another,
  and a statement that does not read, before a plan is made of it. So is a
  question the reader reckons to take more than ten seconds or about a GiB to
  plan: one of more than 15,000,000 parts as it is planned, of 1,500 joins, of
  10,000 sets of columns that rows are grouped by, of types with more than
  3,000,000 fields, or whose texts hold what a column does more than 4,000
  times. Those five are moved together by `--max-planning-seconds`, and lifted
  by 0. A refusal says what was too much, what to ask instead and which setting
  it is. Most of what comes near a bound takes two to nine seconds on an AWS
  m9gd.4xlarge and holds a GiB or less, with the allocator's huge pages off
  (`MIMALLOC_ALLOW_THP=0`). It is reckoned by how a question is
  written, and some forms take several times that (under "Not in it yet"). A
  plan holds some 2 kB beside that for each row group of each scan in it, as in
  1.0.1, and no bound here counts them: 500 `select`s over a table of 5,000 row
  groups hold 5 GiB, and the mark of the reader's memory is what refuses them
  (507).

  A question could end a reader as well by what it asks of each file, however
  soon it was planned. A filter on a column that is made in several steps has
  all of them written out, and so has what a `min`, a `max` or an `order by`
  with a `limit` asks of the files. Of each file, and of each group of rows in
  it, the reader asks whether the least and the most there answer the filter.
  Where they could not say, the whole of the filter was put into words to tell
  so, a `case` twice, on every thread at once, and nobody read them. Eight
  steps of `case when a > 1 then a + 1 else a end` over 44 files ended 1.0.1 at
  8 GiB within five seconds, by each of 18 ways in which the column came to the
  files, `order by a limit 5`, a `max`, `where a = 7` and `a = 7 as f` with
  `where f` among them, and `explain` of nine by itself. What is long there is
  now said in a few words: the same is asked, and as many files and rows are
  left unread. It costs the planning of a question with so long a filter a
  sixth to a quarter more of its time (under "Not in it yet"). 16 of the 18
  are answered in about a second with 0.3 GiB, and two, which compare the
  column in a `where`, are refused. And the filter
  itself is made anew for each file, on every thread at once:
  `cast(a between a - 1 and a + 1 as int)` in each of ten `with`s and then a
  `max` ended 1.0.1 at 8 GiB, and so did `a + a` in each of 21. That is counted
  now, and is refused from nine such steps, and from 19.

  Every thread that parses, plans or answers has a stack of 64 MiB, of which
  it holds in memory only what it has used. Of each kind of chain that was
  tried, whatever its terms are (`a = 1`, `t.a = 1`, `m['k'] = 'v'`), as many
  are answered as 1.0.1 answered before it ended, or more, but where the next
  lines say less. Among what ended 1.0.1 and is answered: 498 counts put
  together by `union all`, 160 `with`s of a model one upon another, a `case`
  of 2,100 `when`s, 1,990 `not like`s and 1,500 pairs (`(a = 'x' and b = 'y')
  or ...`). What 1.0.1 answered and this refuses unless it is told to plan
  longer, each at the first size refused, and what 1.0.1 took for it:
  - asked for by a filter on one column of the table, with a `with` for each
    step, over 44 files: 8 that each clean it by a `case` (0.2 s and 0.9 GiB;
    ten ended a reader of 8 GiB), 7 by a `case` of two `when`s (1.1 s and 3.1
    GiB; eight ended it), 6 by one of three (1.1 s and 2.3 GiB; seven ended
    it), 5 by one of five (1.2 s and 2.3 GiB; six ended it), 4 by one of ten
    (1.4 s and 2.2 GiB; five ended it), 3 by one of twenty (0.6 s and 1.0 GiB;
    four ended it), and a step sooner of some where rows are joined by it or
    the filter is a long list; 8 by `coalesce(nullif(a, 'x'), 'none')` (0.8 s
    and 1.2 GiB; ten ended it) and 17 that double a number (2.5 s and 0.6 GiB);
  - a `max` or a `min` of everything, or an `order by` with a `limit`, over as
    many files: of 19 that double a number (3.7 s and 2.5 GiB; 21 ended it), of
    12 of `a * a - a` (3.6 s and 2.5 GiB) and of 9 of `cast(a between a - 1 and
    a + 1 as int)` (14 s and 7.3 GiB; ten ended it). Of those that clean a text
    by a `case` more pass than it answered: ten ended it, and 15 are answered
    in 7 s with 0.9 GiB;
  - by a filter on attributes or on two columns, with a `with` for each step:
    16 that clean an attribute by a `case` (10 s and 1.8 GiB), 8 by one that
    names it in two `when`s and in two branches (3.2 s and 0.7 GiB; ten ended
    it), 15 by
    `coalesce(a, b)` (7.7 s and 1.3 GiB), 10 by `coalesce(nullif(trim(a), ''),
    b)` (9.7 s) and 14 by a `case` of `trim` (26 s);
  - a number made of a comparison of a text made of a number, 12 one upon
    another (`cast(cast(a as varchar) in ('1', '2') as int)`, or `~`, `!~`,
    `similar to`), of which the first few in order, the `max` or how many
    different are asked (9 to 20 s, and each step more takes three times as
    long), or 18 of `cast(a = 1 as int)` (2 to 10 s): write `case when a in
    ('1', '2') then 1 else 0 end`, of which 60 pass;
  - a `with` for each step that names the one before twice: 16 united (5.8 s
    and 1.6 GiB; 17 that nothing names, 0.5 s), 11 joined or asked by `in`
    (0.5 and 0.7 s and 0.6 GiB, and 4 GiB with huge pages on), a share of a
    total 14 deep (17 s and 1.9 GiB), a funnel of 56 steps, each counted (3.9
    s and 5.2 GiB);
  - a `cube` of 14 columns (8.4 s and 4.5 GiB over 200,000 rows on 16 threads;
    one of 16 ended a reader of 8 GiB, and so did `explain` of 2,400 sets
    written out, 61 kB), and `explain` of 900 sets that are each a column of
    their own (1.9 s and 1.2 GiB; asked, no more than 64 columns are
    answered);
  - what rows are put in order or told apart by: a row told from others by 91
    columns in one text (12.8 s), and rows in the order of time and then of
    118 in one text (8.1 s); after another key, 282 columns added up in an
    `order by` (7.8 s), 236 with a key after them (7.3 s), 324 in a window's
    (6.9 s) and 217 in a `partition by` (6.5 s); where two columns beside it
    are known to be equal, or one is another and one more (`select a, a + 1 as
    b from t order by a + a + ...`), 145 in an `order by` (some 11 s, and 26 s
    for 192), 121 that are each multiplied (11 s), 161 in a window's (7.0 s),
    140 in a `partition by` (6.7 s) and 270 in a `group by` (7.5 s); and where
    a window numbers rows by such a sum, 386 with `where n = 1` over it (9.3
    s), 374 with a join (6.3 s) and 542 with a `select` that makes a column of
    another (7.3 s);
  - rows in the order of 8,300 attributes, one after another (10 s);
  - a list that rows are filtered by, `a in (1, 2, ...)`, of 35,400 numbers (6
    s) or texts (7.6 s), or of 25,000 asked of an attribute (11 s), which
    grows with the square of them: `a in (select * from (values (1), (2),
    ...))` has no such bound;
  - structs of a column twice, 17 one in another of which nothing is asked
    (0.1 s) and 15 that are selected (5.1 s), or 14 that are grouped by (22
    s); a text put to itself 12 times (9 ms of one letter, and 4,096 times the
    text there is of any);
  - a step that asks the one before it for a value, `100.0 * count(*) / (select
    a from step1)`, 22 or 23 one upon another (15.8 and 15.4 s), which is
    planned twice for each: join the step before, or take it with `lag(a) over
    (order by step)`;
  - in one expression: 15 `case`s in one another under a filter on one column
    (0.2 s and 0.8 GiB; 18, 1.2 s and 3.9 GiB), 11 of `x = any (select ...)` or
    `x >= all (select ...)` (2.2 GiB, and no answer in 25 s), 21 of `map(['a'],
    [...])['a']` (18 s); `coalesce`s in one another, 10 where each holds a
    `nullif` (16 s), 14 that are each the first argument of the next (19 s of
    attributes that are selected; 13 under a `where`, 4.8 s), and 20 that are
    each the last argument of the one before, or as many `case`s each in the
    `else` of another (7.6 s and 1.2 GiB; 45 ended it), while one `coalesce(a,
    b, c, ...)` or one `case` may be as long as a question is; 18 `between`s (5
    s), 19 casts to a text whose `length` is taken (0.1 s, and 2.2 s and 3.8
    GiB for 23), 21 comparisons each cast to a number (2.6 s, and 10.6 s for
    23), 410 lists joined by `||` (9.8 s) and 353 slices of slices (5.2 s).

  The columns of a `select` are no chain and have no such bound, nor have the
  `when`s of a `case` that says anything but true or false, or whose `when`s
  each compare a column with a value of their own. None of some 4,800 questions
  of the documentation, the tests and the benchmarks comes near a bound, and
  looking at one takes 0.01 ms as a rule. 17,262 more were made up as people
  and agents write them, 12,374 of them of one to eight `with`s that each
  clean, name or bucket some of their columns, by a `case` of two to five ways
  among other things: none was refused, at 3 as at 10, and none of 6,292 that
  1.0.1 was asked too has other rows. Which columns a step rewrites was drawn
  for each; who rewrites the same one in every step meets the bound above.
- **A gzip body of several members is taken whole.** A gzip body may be
  several members one after another, which is what appending to a compressed
  file makes, and what it holds is what all of them hold. In 1.0.0 and 1.0.1
  a sender of such a body lost rows and was told they were stored: a server
  read the first member and answered 200, the rows of the others were in no
  table, and nothing said so. That was where the last member held as many
  bytes as the first or more; where it held fewer the request was refused
  (400). Now every member is read, and a body with bytes after its members
  that are no member is refused (400, or 413 where the last four of them,
  which say how long a member is decompressed, say more than a request may
  be): a request is taken whole or not at all. Such bytes were passed over
  before where the last four of them did not say a size that was too large,
  so a body with a new line after it was taken, all of it, and is not now. A
  zstd body of several frames was never taken in part, but one whose first
  frame said its size was refused where the others held anything; it is taken
  now. The log keeps a compressed request as it arrived, but for one of
  several members, which it keeps as one, so that a later start with lower
  limits reads all of it or says that it does not. What an earlier release
  answered and had not committed is replayed with every member, where
  together they are a request within this start's limits: more than that
  release would have stored of it, and what its sender was told was stored.
  Where they are not (a later member that is no request, or more bytes or
  rows than a request may have) the first is replayed alone, which is what
  that release would have stored, and the start says so, with how many bytes
  come after it and how many rows they hold, where those could be counted; so
  it says of a member that is cut short, after the others are replayed. A
  body of one member costs what it did: the same call says how much of the
  body it read.
- **`word_terms` asks for every word it is given.** Where the rows are read
  for it, as they are for rows no index holds yet, for a table without one
  and beside another filter, a question of more than 64 words went by the
  first 64 in text that is ASCII: a row that lacked the sixty-fifth was
  found. The index asked for them all, so the same question had one answer of
  the index and another of the rows. So it was in 1.0.0 and 1.0.1: an asker
  was given rows that do not have all the words that were asked for, and more
  of them in a count than there are. Every word counts now, however many they
  are. A question of 64 words or fewer is answered as it was and costs what
  it did.
- **An answer sent whole has a most in bytes.** Sent as one JSON object, it
  was bounded in its rows (100,000) and not in its bytes. In 1.0.0 and 1.0.1
  anyone who might ask could end a reader so, and every other asker's
  question with it: `select repeat('x', 200000) as s from range(0, 100000)`
  had it hold 62 GiB, the whole of its machine, and the kernel ended it. Such
  an answer is now refused with 507 (kind `memory`) where its rows are more
  than 512 MiB as they are sent (`--max-answer-bytes`): that one within a
  tenth of a second, the reader at 1.7 GB, which is the first 8,192 of its
  rows. The rows are written as they are read, where they were gathered first
  and written after, so an answer is held once and not in two forms, and no
  more of a longer one is held than the most. An answer within the most is
  the same to the byte and as soon: 100,000 log records of an ordinary kind
  with every column are 76 MB, a seventh of it. Text in lists, structs and
  maps is counted as any is, before the row that holds it is written: a
  million texts that `array_agg` put in one row are refused at what the list
  itself takes. **One question can still take a reader's memory in two
  ways.** Rows are counted once a batch of them is made, and nothing bounds
  the first: ten such columns had a reader hold 15.8 GB before the question
  was refused, and one list of a constant, which is worked out while the
  question is planned, 12.6 GB. That is the next release's to mend. And a
  form sent as its rows are read (lines of JSON, an Arrow stream, CSV, a
  Parquet file) has no most: the reader holds about four batches of it for as
  long as its asker takes them slowly, 8.7 GB of that one column. Of a
  table's rows either is little. docs/sql-endpoint.md says what to give a
  reader whose askers are not trusted.
- **What a scan is told to read grows with the row groups it reads, and not
  with their square.** For each row group it was to read a scan was given a
  list as long as all the row groups of that file, and nothing counted the
  lists. So it was in 1.0.0 and 1.0.1: anyone who might ask a table that has
  files of thousands of row groups could end its reader with a question or
  two that read them whole. A file was one row group unless
  `--row-group-rows` said less, and merges put small ones together, so it
  took such a setting to have them. (From this release a row group also
  ends where the different values of a resource or a scope fill a
  dictionary page, which is far from thousands: some 190 of a million
  rows where 50,000 pods each said 8,000 bytes, and 4 to 8 once merged.
  "A request that is more than one file" in docs/running.md.) This
  release's program before the change
  held 4.2 GiB for a `select distinct` of an attribute over one file of
  12,000 row groups of a row each, and 24.4 GiB for one over six such files,
  where the same 72,000 rows in ordinary row groups took 0.06; twelve such
  questions, each given up after 200 ms, had it hold more than the 48 GiB it
  was given, because what a question had begun to plan was planned to its end
  behind it. Now each row group read whole takes at most three entries, whatever
  its file has: 0.5 GiB and 2.4 GiB, planned in 0.1 s and 0.3 s where it took
  0.3 s and 2 s or more. They are counted to the question, which is refused
  (507, kind `memory`) where they are more than it may hold. A question given
  up is planned to its end still, which here is a few tenths of a second: the
  twelve held 2.7 GiB at the most.
- **What a large limit or offset takes is counted before it is taken.** A
  question for the first groups in an order (`select distinct v ... order by v
  limit n`, `select v, max(t) ... group by v order by 2 desc limit n`) keeps
  those alone, in a step that makes room for all of them, an offset's too, on
  each of its streams before the first row, 550 bytes each, and counts none of
  it. In 1.0.0 and 1.0.1 anyone who might ask could end a reader with one such
  question, whatever the table: a limit of a hundred million, or an offset of
  10^12, did it every time over a table of one file with ten rows, and an
  offset of a million over one of many files. Sixteen askers at once of the
  first 10,000 of six million values did it to a reader of 8 GiB in a tenth of
  a second. What the best groups may take, with twice the length of their
  texts, is asked of the question's memory now before the first row, and they
  are kept on fewer streams. Where there is no room for that, or where limit
  and offset are more than 10,000 (`--best-groups`), every group is kept and
  counted, as for any grouping, and the question answered or refused in order.
  The sixteen are answered at 2.6 GiB, and sixty at 4.7; the offset of a
  million at 1.5 GiB in a second. **What it costs** is with long keys and a
  large limit: each such question asks for 576 bytes and twice the key's
  length for each group of its limit, on seven streams for every eight
  threads. Of keys of 1,000 bytes and a limit of 10,000 a reader of 8 GiB on
  16 processors has room for eight at once, and of sixteen asked together
  between two and all were answered.
- **A reader whose threads are held by questions that no one asks any longer
  says so, and is started again.** The making of a plan is one turn of a
  thread that answers questions, and a question whose asker is gone ends when
  its turn does. So one whose plan has no end keeps its thread for good. In
  1.0.1 sixteen such questions of 3 KB, `with`s over one another, at once or
  one after another, had every thread of a reader on 16 processors: it
  answered nobody from then on, `/readyz` went on saying that it was ready,
  and nothing started it again. Such questions as are known are refused before
  they are planned now (`--max-planning-seconds`). Should another get through,
  or that bound be lifted: those whose askers are gone and that are still at
  work are counted (`siglake_query_questions_left_at_work`), give their places
  back, and the log tells of them by their time, length and digest, without
  their text. With 13 of them on 16 processors (`--unwell-at`) the reader says
  at `/healthz`, which is new to it, and at `/readyz` that it is not well. The
  manifest's liveness probe asks the first of them now: Kubernetes starts the
  reader again after about a minute, and gives it no questions meanwhile.
  Nothing else starts a reader again: without an orchestrator, watch the
  count. **What is left**: a plan that is being made is not ended, and sixteen
  without an end stop the reader until it is started again. A reader may be
  given threads to spare (`--spare-threads`), which have it go on answering
  meanwhile, and let more plans be made at once than its memory may bear: it
  has none unless told, and they are to be tried and not relied on in this
  release: with them an ordinary question was seen to stand still until its
  time was over ("Questions left at work" in docs/running.md). Ordinary
  questions pay nothing for this that was measured: of four kinds, asked by
  16 and by 64 at once, the answers a second are within 3 in 100 of the same
  reader's without it, and the middle answer took no more than 2 in 100
  longer.
- **The question that holds the most is given up where a reader's memory is
  nearly full, if the reader sees it in time.** Some steps of a question take memory that they do not
  count. In 1.0.0 and 1.0.1 one question at such a step (`array_agg` of long
  texts) could have a reader of 8 GiB ended by the kernel within seconds, and
  every other asker's question with it. A thread of the reader's own looks at
  the memory it holds now, and past `--memory-full-mib` the question that
  holds the most, as the allocator tells it, is given up: 507, kind `memory`,
  with what it held. The others go on. It is the last line and no bound ("Not
  in it yet"): `array_agg` of 180,000 texts of 100 KB was given up on 8
  readers of 8 GiB and ended 3, and a step that makes gigabytes within a tenth
  of a second is not seen in time at all: it ends a reader as it did in 1.0.1.
  `--no-memory-watch` does without it,
  `--memory-ahead-ms` has it look ahead, and `/metrics` counts what it does
  (`siglake_query_memory_full_given_up`, `siglake_query_memory_full_let_go`).
- **Many long rows are read and put together by the text they hold.** A
  question read 8,192 rows at a time however long they were, in 1.0.0 and
  1.0.1 as well: rows of 8 MB, 960 of them among a million, had one question
  for all that one user's rows say hold 6 GiB, and four askers of it ended a
  reader of 8 GiB; and where 200,000 of 712,000 rows repeat one value of 64
  KiB, one asker of the longest of that column (`select
  max(octet_length(resource_schema_url)), count(*) from logs`) ended 1.0.1 at
  6 and at 8 GiB, and is answered in a second at 1 GiB. As many rows are read and put together now as hold 32 MiB
  of long text (`--batch-text-mib`), by what the file says of the pages that
  are read, and as many as ever where long texts are few. And a batch is
  counted as what it holds: Parquet's reader makes room for one by the average
  of the page, so that short rows before long ones in their page were counted
  as if they were long, and one such question over 480 rows of 8 MB among 1.8
  million was refused or answered by where in a page they began. It is counted
  at half of what it was, and holds what it held. **What it costs** is on a
  table whose row groups hold over a gibibyte of one column in rows of
  megabytes. Whole rows chosen from every page of it take 2.4 to 3.9 s where
  they took 0.4 to 1.0, at 0.5 to 0.7 GiB where they held 2.5 to 6; sixteen
  such askers were all answered, of files this release wrote. The time goes to
  the number of batches: 125,000 of 8 rows over 29 columns where there were
  124. And the latest few rows, where the newest pages hold such rows, take
  0.7 s where they took a hundredth. And a grouping that keeps a long text of
  each group (`first_value(body ...)`, `last_value`) keeps one on every
  thread, where a table of fewer files than the reader has processors gave
  rows to only some of them before: the first and the last prompt of 2,000
  users, of 30,000 prompts of 64 KB in 8 files, was refused in half of the
  runs (6 of 12) on a reader of 8 GiB with 16 processors, where it was always
  answered. `--batch-text-mib 512` answers it. In 18 and in 25 files both
  answered it, and this release held less. A table of ordinary records with
  one of a megabyte here and there is read as it was.
- **More text than a column can hold is refused as memory.** A step that came
  to more than 2 GiB of text in one column of one batch, as `array_agg` of
  long texts or `a || b` does, had its question refused as the asker's fault
  (400) or as a failure of the reader's (500), by which step it was. It is
  507 now, kind `memory`, and says what to ask for instead.

- **Upkeep no longer deletes a file stored a moment ago on a table whose
  oldest version is dated ahead of the present.** Upkeep deletes the
  objects no version names that are older than the oldest version in the
  store by more than an age, a day unless told otherwise
  (`--upkeep-orphan-secs`). A version bears the time of its writer's
  clock. In 1.0.0 and 1.0.1, on a table whose oldest version was dated
  further ahead of the store's time than that age, by a writer whose
  clock ran fast, the line fell after the present: files stored a moment
  ago, which their writer had not yet committed, were deleted, and the
  commit that followed named files that were gone. The line is now the
  earlier of that version's time and the clock of the machine that runs
  upkeep, less the age. Nothing is deleted that was not deleted before.

### Not in it yet

- **A bound on all that questions take.** What can still end a reader that is
  given a limit by its container, in 1.0.0 and 1.0.1 as well:
  - One call that makes one huge value, or a long one for each row, in most
    places where a question can put it: `range` and `generate_series` of some
    2^31 numbers, and `unnest` over one; `repeat`, `lpad` and `rpad` to 2 GB
    or by a column; `array_repeat`, `array_resize`, `make_array`,
    `array_concat` and `array_to_string` of such; `concat`, `||`, `concat_ws`,
    `replace`, `regexp_replace` and `encode` over a `repeat`. `select range(0,
    2147483647)` and `select max(length(repeat(body, 200000))) from logs` each
    end a reader of 8 GiB within four seconds. That is one step, in which
    nothing is counted and nothing can be stopped, so giving up the question
    that holds the most does not help: of 546 questions made to take much,
    asked one at a time, 320 ended a reader of 8 GiB, and 318 ended one of
    1.0.1. Some are refused for memory sooner: `distinct` over such texts
    ended the reader and is refused within two seconds, and `repeat` to 2 GB
    in an order failed or ran out of its time after 18 to 20 s and is refused
    after 5 to 7. A reader whose askers are not all trusted is given a limit
    of its own, so that it ends alone and is started again.
  - Another step that takes gigabytes in one go. `a.b || c.b` of texts of 60
    KB over a cross join takes a gigabyte on each thread and ends one of 8
    GiB, and `array_agg` or `string_agg` of more long texts than the reader
    has memory for can end one. An honest mistake does it: a table joined with
    itself by a column that has one value in every row, the time condition
    forgotten, and the other side's texts gathered (`select a.service_name,
    string_agg(b.body, ', ') from logs a join logs b on a.severity_number =
    b.severity_number group by 1`, over 200,000 rows and 22 MB of text) ended
    a reader of 8 GiB in 9 of 10 runs, within 2.5 s, and 1.0.1 in 3 of 3.
    Joined by a column of nine values it was refused (507) in 10 of 10. No
    setting was found for it short of a mark at half of the reader's memory
    (`--memory-full-mib 4096`: given up in 3 of 3 runs, at 4.6 GiB at the
    most). `--memory-ahead-ms 150` held made-up text gathered in a list in 10
    of 10 runs and this join in none of 10; `--memory-full-mib 5632`,
    `--questions-memory-mib 2048` and `--threads 4` did not hold it either.
    Very many made columns do it too: `select severity_number + 0 as c0,
    severity_number + 1 as c1, ...` of 5,000 such over 200,000 rows ended a
    reader of 8 GiB in 9 of 10 runs, within 2.5 s, and 1.0.1 in 3 of 3; of
    4,000 and of 3,000 it was refused (507) in 10 of 10, and 3,000 ended
    1.0.1 in 3 of 3. A reader of 14 GiB refused the 5,000 in 10 of 10, where
    they ended 1.0.1 in 10 of 10; with the allocator's huge pages allowed
    (`MIMALLOC_ALLOW_THP` not set to 0) they ended that reader too, in 6 of
    6.
  - Distinct counts of tens of millions of short values. `select
    severity_text, count(distinct trace_id) as a, count(distinct span_id) as
    b from logs group by 1 order by 1` over 125 million rows ended a reader
    of 8 GiB in 6 askings of 6, within eleven seconds, and 1.0.1 as often.
    No mark that was tried kept the reader from it (`--memory-full-mib` from
    5632 to 7168, where 7680 is what such a reader has unless told
    otherwise). `count(distinct body)` and `count(distinct trace_id)` under
    the same grouping, over a quarter of those rows, ended it in 28 askings
    of 30, and 1.0.1 in 25 of 30. Over six tenths of the rows and over all
    of them that question is refused (507) in 6 of 6, where it ended 1.0.1
    in 6 of 6. A reader of 16 GiB answered the quarter in 6 of 6.
  - A pattern that is each row's own text. `where regexp_like(body, body)`
    makes a pattern of every row, and those are counted to no question: 1.9
    to 2.9 GiB on 16 threads over 64 files. It and two spellings like it
    ended a reader of 2 GiB in 8 of 12 runs, and 1.0.1 in 7 of 12; none of
    3 or of 4 GiB.
  - What is made while a question is planned, which can be given up and does
    not stop for it.
  - Many questions at once that take much as they begin: 48 that each count
    the different ones of 600 values of 3 MB end one of 8 GiB.
    `--memory-ahead-ms 150` saved it, and gives up large questions that would
    have fitted.
  - Several questions at once for whole rows of a table that an earlier
    release wrote, with rows of megabytes close together. Of one with 480 rows
    of 8 MB among 1.8 million, four askers of one user's rows each end a
    reader of 8 GiB, and 1.0.1 with them; one at a time is answered. Two at
    once end none and are mostly refused: 3 answers and 85 refusals in 12 s,
    or 5 and 22 with `--memory-high-mib` at the value of `--memory-full-mib`.
    A higher `--questions-memory-mib` does not help.
  - A grouping by long keys on a small reader. Where one key in eleven is of
    39,000 bytes and those come first in order, one question for the first
    1,000 ended a reader of 4 GiB in 11 of 268 runs, and 1.0.1 in 10 of 10; it
    is given up in the others. What the grouping kept is written out and
    copied in one step at its end, a gigabyte in a tenth of a second, after
    the reader was past its mark. So it is where there is no room for the best
    groups and every group is kept. Of values of 3,900 bytes, sixteen askers
    at once of the first 10,000 are mostly refused by a reader of 8 GiB, and
    ended it in about 3 of 100 runs (6 of 191); this release's program before
    these changes was ended in 3 of 3. The reader comes to its limit in nearly
    every such run, so whether it lives is luck. A reader of 4 GiB that serves
    groupings over long keys can set `--memory-full-mib` to three quarters of
    its memory (3072): none of 92 runs of the question that could end it did
    so then. With 16 heavy questions at once, one of them may be refused that
    would have been answered. No other size was measured.

  "What a question may take" in docs/sql-endpoint.md says what to give such a
  reader.
- **A place in line for questions that find no room.** One that needs more
  than is free is refused at once and does not wait for the others to end. So
  of many groupings at once with long keys and a large limit fewer are
  answered than there is time for, and at times none: one that finds no room
  for its best groups keeps every group and fills the room for the others.
  Sixteen askers of the first 10,000 of keys of 250 bytes on a reader of 4 GiB
  had 7 answers in one run and none in two others.
- **A reader past `--memory-high-mib` that serves everyone.** Asked more heavy
  questions than it has memory for, it reads one row group at a time and
  answers next to nobody for as long as that lasts, a question of 5 ms after
  up to a minute; so it is in 1.0.0 and 1.0.1. With `--memory-high-mib` at the
  value of `--memory-full-mib` questions are refused instead of all waiting,
  and others are answered. A reader that is ended without it is ended with it.
  1.0.1 can be set so too: with 24 askers of a funnel over many steps and 15
  of short questions it answered the short ones 3,600 to 3,700 times in 110 s
  where it had 250, and the funnels no more often (5 and 6 times). No other
  load was run on a 1.0.1 set so. `siglake_query_scans_waiting_row_groups`
  shows where a reader stands still ([what a reader
  holds](docs/running.md#what-a-reader-holds)).
- **A grouping by names of megabytes, counted as what they are.** `select
  service_name, cast(date_trunc('hour', timestamp) as bigint), count(*) from
  logs group by 1, 2` was refused (507) by a reader of 6 GiB with nobody else
  asking, over 40,000 rows in 3 files, merged, with two service names of 2
  MiB. It was seen four times, only where a service's name is megabytes long.
- **A reader that is asked about many workspaces and stays as quick.** What
  every question costs grows with the workspaces the reader was asked about
  since it started, whatever the size of the catalog. One asker's `select 1`
  took 0.14 ms after one workspace, 42 ms after 1,000, 0.2 s after 4,000 and
  1.0 s after 16,380, with the three tables of each asked once, and the reader
  held 96 MiB, 376 MiB, 1.1 GiB and 4.0 GiB. 1.0.1 has it too: 36 ms, 184 ms
  and 959 ms, and 4.0 GiB at the last. That is some 21 microseconds a question
  and 82 KiB for a table. A reader keeps an entry for each table it has found
  and reads the counters of all of them as a question begins and again as it
  ends, for the few that the question's `stats` say. No setting removes it,
  and a new reader starts empty: start one that serves many workspaces anew
  from time to time, or give each reader of a fleet a bounded set of them. It
  is for the next release to mend.
- **A live tail, and a query language for metrics.** 1.0.0's list
  planned both for 1.0.2. Neither is in it, and no release is named for
  either: metrics are asked in SQL, and rows that came since a question
  are seen by asking it again.
- **A question refused for memory within a second of a large question's
  end may be answered when it is asked again.** A question asked the
  moment a large one ends can meet the mark of the reader's whole memory
  (`--memory-full-mib`) for memory that the one before has freed and the
  allocator has not yet handed on, and is refused (HTTP 507, kind
  `memory`): 1 of 32 was, asked straight after a sort that had filled the
  reader to its mark. The reader has that memory handed back before it
  sends the refusal, in 0.1 to 0.7 s, so the same question asked again a
  second later may be answered. The reader does not yet ask again itself,
  nor say in the refusal when to
  ([what a reader holds](docs/running.md#what-a-reader-holds)).
- **A server's tables apart from each other.** Where one table's store refuses
  its files for good (a prefix or a key, a full or read-only mount), the files
  of the server's other tables wait once those of the refused one fill the
  room for files on their way, and requests are then answered 429. No row that
  was answered 200 is lost: it is in the log until the store takes files again.
  It is so in 1.0.0 and 1.0.1 after more requests ("When the store fails" in
  docs/running.md). And a table's first batch is held back by none: a server
  that writes five tables at once holds five batches, whatever `--workers`
  says, and is to have the memory for them.
- **What the merges and the batches hold, bounded together.** Merges are
  counted by how many run, and a merge holds what its sources ask of it: some
  160 MiB, up to 4 MiB of each part of each source's index, and the first words
  of all their blocks. An allowance they share with the batches is what a
  server that is given little memory is to have in 1.0.3. `siglake compact`
  goes by the processors and not by the memory: half of them for merges of each
  kind, unless `--jobs` and `--old-jobs` say less.
- **A text said once of more than 8 MiB kept once in its files.** It is
  written out in every row it stands over ("A short request that is very
  large", above).
- **Some questions of 128 steps or more over one another do not end before
  their time is over.** Each step that gathers rows before it gives any lets
  the others have the thread after 128 of them have asked in turn, and starts
  again from the first: 128 aggregates or windows over all rows over one
  another, which are refused above 120 now, but also as many `group by`s over
  one row or a few, or as many `with`s each cross joined with one row, which
  are not. `--max-seconds` or its `timeout_ms` ends such a question (504), and
  until then it holds processors: of the `group by`s over 1,000 rows, every
  one there is. In 1.0.1 the `group by`s did the same, and 120 such joins
  ended the reader.
- **Planning as quick as 1.0.1's.** Two things take longer to plan than they
  did there. The answers are the same.

  The first is a question whose every step uses the step before it twice.
  Saying a long filter in a few words (under "Fixed") is paid for when such a
  question is planned: six and eight steps take 16 to 27 in 100 longer than
  in 1.0.1, and with the saying taken out of this release's program they take
  what 1.0.1's do. `case when a > 1 then a + 1 else a end` over itself took
  some 26 and 346 ms where 1.0.1 took 21 and 276, and
  `nvl2([length(a)], length(a), a)` some 36 and 469 ms where 1.0.1 took 30
  and 385 (the published programs of this release's last candidate and of
  1.0.1, asked in turn on an AWS m9gd.4xlarge, the middle of 30 askings, a
  table of 200,000 rows in two files). `--max-planning-seconds 0` changes
  nothing of it. Where planning is most of an answer the whole answer takes
  as much longer: the `case` of eight steps 388 ms where 1.0.1 took 318.

  The second is every ordinary question that was timed for this, and its
  cause is not known. Over those two files three of them took 0.1 to 0.2 ms
  longer to plan, with the saying above or without it, and their whole
  answers 1 to 5 in 100 longer. Over tables of more files it is more. Of 64,
  512 and 4,096 files of 200 rows each, all of them in the question's range,
  `select max(body) as n from logs` took 0.6, 1.8 and 12.2 ms to plan where
  1.0.1 took 0.5, 1.3 and 7.7; the first row by `body`,
  `select body as a from logs order by a limit 1`, 0.6, 1.9 and 13.4 where
  1.0.1 took 0.5, 1.5 and 9.1; and the greatest `body` and the count of each
  service among a filter's rows 1.1, 3.9 and 29.5 where 1.0.1 took 0.9, 3.2
  and 22.9: 1.15 to 1.6 times as long, and at 4,096 files 4.3 to 6.6 ms
  more, of which some 0.15 ms is time that 1.0.1 leaves out of its figure
  (`begin_ms`, under "Changed"). Their whole answers at 4,096 files took
  56.2, 56.4 and 78.2 ms where 1.0.1's took 51.9, 52.2 and 69.5 (the same
  programs and kind of machine, three readers of each in turn, the middle of
  75 askings by the reader's own clock, nearly all of them answered with
  nothing read from the disk). Of eight other forms at 4,096 files, asked of
  a program built from the candidate's source and of the published 1.0.1,
  three took 4.2 to 4.6 ms longer to plan, three 1.3 to 1.5, and a count of
  all rows and one row in no order 0.25 at the most. Not measured: a
  question whose range holds few of a table's files, larger or merged files,
  more than 4,096 files, a table in an object store, x86, and many askers at
  once. Planned for 1.0.3.
- **A changed bit in what a table keeps of its files, noticed before
  anything is deleted by it.** A table's lists of files
  (`vN.files.json.zst`, `current.files.json.zst` and the list beside a
  gathered manifest) are stored without a checksum of their own, and so are
  a manifest and the JSON that closes an index file. What follows takes a
  store that gives back an object with a bit changed, which is damage in
  the store and not a write cut short. Most such bits make a list that
  cannot be read, and it is passed over. Some make another list: of the
  5,648 bits of the list of a table of 12 files, 230 gave one that passes
  every check and names another data file, and 1,168 one that names another
  manifest. A reader answers by such a list, with a count that is short, or
  right with other rows in it, with 200 and no word; and upkeep deletes by
  it. On a server's own settings, one bit changed in the list of the newest
  version had all 12 live data files of the table deleted at upkeep's next
  look, the versions before being past their keep time
  (`--upkeep-keep-secs`), and the table could not be read; one bit in an
  older version's list had 8 of the 12 deleted, which a merge had just
  copied, so that no row was lost. Nothing was said in the log, and a twin
  of each table with no bit changed lost nothing. One bit in the list
  beside a gathered manifest had `siglake upkeep --orphan-secs 86400` delete
  every live data file of a table of 125. One bit in a data file's path in
  a commit's manifest is carried into the list when the manifests are
  gathered, and the upkeep after that deletes the file. And one bit in the
  JSON that closes an index file has `siglake merge` write, with no word, an
  index that names no columns: a condition that index answered is refused
  from then on, over the whole table (none of 886 such bits gave a wrong
  answer). The published 1.0.1 did the same in each of these four runs.
  Planned for 1.0.3: lists with a checksum, and nothing deleted or carried
  on by a list that has none.
- **A table without a catalog whose newest metadata file is gone, refused
  by a writer.** Where `vN.metadata.json` is no longer in the store and the
  version hint still names N, a writer opens the table at the version
  before, of which its log says only the version it opened at, and commits
  a new version N. The rows of the lost version are out of the table (50 of
  400 in a run), and upkeep deletes their file a day later
  (`--upkeep-orphan-secs`); until then it is in the store. Planned for
  1.0.3.
- **A changed bit in a term pack's trailer, refused by the pack's name.**
  Of the 200 bits of the last 25 bytes of a small pack, 5 have the thread
  that reads it panic: the question is answered 500, the reader goes on,
  answers what needs no pack, and answers that question rightly once the
  pack is whole again. 45 more are refused without the pack's name. A pack
  that has lost 26 bytes or more from its middle is read past its end, and
  the questions that go by it are answered 500 in the same way (4 of 13 in
  a run); `--no-term-packs` answers them. 1.0.1 does the same in both. A
  reader whose address space was held to 12 GB ended once in 160 spoiled
  packs. `siglake pack` makes a damaged pack anew. Planned for 1.0.3.
- **Every question at fault told so.** Some are answered 500, in the words
  of a fault of the reader's own, where a function of the engine or its
  planner fails over what it was given: `select lpad(s, (-16), s) as x from
  (select 'a' as s) q0`; `select count(*) from logs where
  map_entries(log_attributes) is not null`; `select max(log_attributes)
  from logs`; `select map([1], ['a'])` asked for as JSON; and a subquery
  without columns as an argument of an aggregate (`select regr_count(a,
  (select from (select 1 as a) g2)) as a from (select 1 as a) g1`). The
  reader goes on after each. 1.0.1 answers them the same. Planned for
  1.0.3.
- **What the requests under way hold, bounded together.** They are not
  counted together yet ("A short request that is very large", above: one
  worker in 3 GiB was ended by four requests at once of 256 MiB
  decompressed), and how a body is packed tells as well: a zstd body in one
  frame that does not say how long it is unpacked holds more than one that
  does. In another run, of other bodies, four senders at once of 250 MiB
  decompressed were taken by a server of one worker in 3 GiB where the
  frame says its size, at 2.1 GiB, and where the body is a frame for each
  MiB without one, at 2.8 GiB; they ended it where one frame holds the body
  and says no size. Three such senders ended it too, and two and one were
  taken, at 2.6 and 2.9 GiB. 1.0.1 was ended by one such sender, and by
  four senders of bodies of 60 MiB in six of seven ways of packing them.
  Planned for 1.0.3; a smaller `--max-decompressed-mb` is what bounds it
  until then.
- **What a reader holds of questions that are still arriving, bounded.** A
  reader keeps the body of a question as it arrives, up to
  `--max-question-bytes` (1 MiB), with no limit of time on one that comes
  slowly or never ends and no bound on how many arrive at once. 1.0.1 does
  the same. Connections that each sent nearly a MiB to `/api/v1/sql` and kept
  the last of it back ended a reader of 8 GiB without tokens at 5,436 to
  5,451 of them in three runs, and one of 1.0.1 at 5,336 to 5,473 (the
  published programs of this release's last candidate and of 1.0.1, over
  HTTP/1.1), some 1.5 MiB held for each. In the candidate it is so at
  `/api/v1/explain` and at `/mcp`, which 1.0.1 has not, as at `/api/v1/sql`:
  2,500 such connections held 4.0 to 4.1 GiB at each. A body stopped after
  its first byte, one sent a byte a second and headers that never ended were
  all still open after 60 s.

  Where a reader has tokens, a body is kept only of a request whose token may
  ask. In both programs 2,500 requests at `/api/v1/sql` with no token, with
  one the reader does not know and with one that may only send were refused
  (401, 401 and 403) before the body was read, and held nothing; with one
  that may ask, of whichever workspace, they held 4.0 to 4.3 GiB. A reader
  without tokens can be held so by whoever reaches its address.

  `--max-questions` and `--questions-memory-mib` do not bound it, since they
  count a question once its body is read: at 1 and 64 the candidate held 6.4
  GiB for 4,000 connections. What helps until it is mended: tokens; and
  something before the reader that takes a question whole before it hands it
  on, and bounds how many it takes at once and for how long (advice, and not
  run here). Have it count questions and not connections, since one
  connection of HTTP/2 may carry 100. Where questions are short, a smaller
  `--max-question-bytes` has each hold less: a body that says it is longer is
  refused (413) and not kept, at `/mcp` one that is longer by more than 16
  KiB. A smaller limit of open files bounds it over HTTP/1.1 alone, and new
  connections then wait, a health check's among them: at 1,024 the candidate
  held 1.7 GiB at the most and at 4,096 6.5 GiB, and was not ended. Planned
  for 1.0.3.
- **A question may still end a reader, or hold it for long, that the bounds on
  planning let through.** They reckon by how a question is written ("What a
  question may take" in
  [docs/sql-endpoint.md](docs/sql-endpoint.md#what-a-question-may-take)), and
  are light on some that name a column several times in each of many steps. Of
  a table of 44 files, on 16 threads and 8 GiB, unless it says otherwise:
  - **One question can end a reader of 8 GiB, as in 1.0.1, and no setting
    closes that.** It names its column several times in each of many steps, by
    a `case`, or by a `coalesce` or a `nullif`, which are planned as one, takes
    a second column along, and asks for the `max` of both, or for the first few
    in the order of the second and then of the first. Ten steps of `case when a
    > 1 then a + 1 else a end` did, over 64 files whatever was in `a`, and over
    44 where it has one value in each; so did ten of `coalesce(nullif(a, 1),
    a)`, which has no `case` as it is written, eight of `case when a > 1 then a
    + 1 when a <= 1 then a end`, and seven of `coalesce(case when a > 1 then a
    + 1 end, a)`. 1.0.1 was ended by eight of the first, seven or eight of the
    second and seven of the third. A step less is answered, and one asker of
    nine of the first held 3.1 to 3.9 GiB over 64 files, and of nine of the
    second 3.5 to 6.2.

    A lower `--max-planning-seconds` refuses some of these. At 3 none of 28
    spellings ended such a reader when one asked alone, at the most steps that
    pass, and none of seven of them, the largest among them, when four asked at
    once. One asker held up to 6.2 GiB, and four can take all there is: of 60
    such tries eight filled the reader and had askers told 507, all four of
    them in some. More at once were not tried.
    A reader
    whose askers are not all known is better started with 3; the default stays
    10 in this release. What passes at each setting, what one asker of it held
    and what else 3 refuses is in "What a question may take". They are the
    spellings that were run, and another may count for less.
  - Nine steps of `coalesce(nullif(a, 1), a)` under a condition made a column
    (`a > 7 as f` ... `where f`) took 26 s, twelve of `coalesce(cast(a = 1 as
    int), b)` and then how many different 21 s, and 15 of `[a, a + 1][1]` and
    then the `max` 16 s. They hold processors: a question asked beside the last
    waited for 10 s. Seventeen steps of the last pass, and over 64 files one
    asker of them kept sixteen processors at work for 38 to 52 s, holding 3.3
    to 5.9 GiB; in four kinds of select of sixteen it was not done in 60 s and
    was told so, and the reader lived. 1.0.1 took as long over seventeen and
    was ended by eighteen, which are refused now. Four askers of the seventeen
    at once filled the reader and ended none: seven of eight were told 507. At
    `--max-planning-seconds 3` fifteen pass, in 9 to 20 s.
  - 17 steps of `nullif(a, a + 1)` and then the `max` held 2.2 to 2.6 GiB, and
    2.3 to 3.9 over 64 files in sixteen kinds of select. 1.0.1 passed eighteen,
    at 6.8 GiB, and was ended by nineteen; eighteen are refused now. Four
    askers of it at once held 3.6 to 5.6 GiB over 64 files and were answered,
    the slowest in 21 s.
  - What a plan holds is not counted to its question: 16 askers at once of 18
    `coalesce`s in one another, a GiB each, ended the reader, as did 16 of ten
    steps of `case when a > 1 then a + 1 else a end` under a condition made a
    column (`a = 7 as f` ... `where f`), in 2 runs of 2: eight of them at once
    were answered, at 5.6 GiB.

  When its time is over (`--max-seconds`, `timeout_ms`) an asker is told, and
  the making of its plan, or of a file's filter, goes on to its end, as in
  1.0.1. After seventeen lists in one another were told so, the reader worked
  on at them for 7.7 s with up to sixteen processors (1.0.1: 7.7 and 9.4 s).
  Ordinary questions asked while they were at work, before that and in those
  seconds, waited 5 to 19 s for their answers, and some of four a second were
  told 503, the reader's places being full of those that waited. Those asked
  after were answered as fast as ever, and `/healthz` and `/readyz` said yes
  throughout. A lower `--max-questions` is what there is against many at
  once.
- **A filter on a column that is cleaned many times over takes long on a file
  of thousands of groups of rows.** It is asked of each group whether what is
  known of it answers the filter, and all of the filter is gone through for
  each. Over one file of 200,000 rows in 4,000 groups six steps, each a `case`
  of two `when`s, take 1.5 s, and 4 s where the filter is a list of three
  values, at 0.3 GiB; and over 15,000 rows in 5,000 groups nine steps of
  `coalesce(nullif(a, 'x'), 'none')` under such a list, which pass there, took
  14 s of one processor. A file is one group of rows unless `--row-group-rows`
  says less or long values of its resources or scopes end one sooner (some
  190 of a million rows where 50,000 pods each said 8,000 bytes, until they
  are merged), and merges put small ones together.

  This is why a chain of `case`s that is filtered or joined by is not let have
  a step more. With the bound off, the first step that it refuses took 0.1 to 3.3
  s over 25 files of one group each, the longest with ten `when`s in a join,
  with 0.3 GiB at the most, and 0.8 for four askers at once. Over one file of
  4,000 groups the same steps took 4
  to 15 s with two `when`s, 7 to 24 s with three and 11 to 40 s with five, of
  one asker, at up to 1.5 GiB; with more `when`s they were not run to their
  end. One number cannot be right for both. 1.0.3 is to count the groups of rows.
- **Two causes of these are in DataFusion, and are met here and not mended.**
  It puts a filter into words for an error that it then drops, where the least
  and the most of a file cannot answer it: the reader keeps those words short.
  And it asks for the type of every column that a scan gives anew for each
  file, which goes through what is made of a column again and again: the reader
  bounds how large that may be, and more strictly than it would have to if the
  type were kept once for a scan. With both bounds off and the words short, 12
  steps of `case when a > 1 then a + 1 else a end` and the first five in order
  had no answer in 60 s and held 7.8 GiB, so the bounds stay as they are. Both
  are planned for 1.0.3. Before them comes what one question can end a reader
  by, above: what a filter with a `case` holds that is made anew for each file
  is to be counted for what it is, or not made anew.
- **A question that groups by an expression and holds it equal to a number
  or a text that stands in the expression itself is refused.** `select
  severity_number / 4 as k, count(*) as n from logs where severity_number / 4
  = 4 group by 1` is refused with 400 and the words of DataFusion's own check
  of its plan (`SanityCheckPlan`), where 14,249 rows answer it; with `= 3`, or
  by `/ 5`, it is answered. So are refused `least(severity_number, 10) = 10`,
  `severity_number % 2 + 1 = 1`, `round(severity_number, 0) = 0` and
  `replace(service_name, 's1', 'api') = 'api'`, in a `where` or a `having`,
  grouped by or under `partition by`; not `severity_number % 2 = 0`, nor
  `coalesce(x, 'none') = 'none'`, nor any of them under `order by`, `distinct`
  or a join. Naming the expression in a `with` and holding the name to the
  value answers it: 24 of 26 such questions tried were answered so, and the
  other two fail by a cast of theirs however they are asked. It is loud and
  gives no wrong answer, and 1.0.1 refuses the same.
- **A `union` whose second part makes a column by `coalesce` is refused with
  500, where what is above it groups or adds up.** `select distinct x from
  (select coalesce(log_attributes['m'], 'none') as x from logs union all
  select coalesce(log_attributes['m'], 'none') as x from logs) q` is told
  "Physical input schema should be the same as the one converted from logical
  input schema". It was seen of a value out of a map of attributes, and of a
  table of metrics' `value_double`, under a plain `union`, `distinct`, `group
  by`, `max`, `sum`, `count(x)` and `last_value`, and of `nvl` as of
  `coalesce`. A `union all` with nothing above it, `count(*)`, `except` and
  `intersect` are answered. The `coalesce` put outside the union (`select
  distinct coalesce(x, 'none') from (...)`) answers it with the right rows,
  and so does `case when ... is not null then ... else 'none' end` in its
  place. It gives no wrong answer, and 1.0.1 refuses the same. Planned for
  1.0.3.
- **A zero of an attribute of the `double` kind, asked for from the index,
  is found by its sign.** `resource_attributes_double['ratio'] = 0.0` gives
  the rows that hold `0.0` and not those that hold `-0.0`, and `= -0.0`
  gives the others, where the two are equal in SQL and where the same
  condition gives both when the rows are read for it: of 48 rows, a third
  each holding `0.0`, `-0.0` and `1.5`, it gave 16 where 32 are right. So
  do `= 0`, a list that holds a zero (`in (0.0, 1.5)`: 32 where 48) and
  `between 0.0 and 0.0`. It is so where the index answers the condition
  and no row is read for it: run on a table of logs, for an attribute of
  the resource, which is in the index by default, and for a record's own
  where the table was made with `attributes` in `--index`. The index
  holds the scope's attributes, those of a table of spans and every
  attribute of a table of metric data points in the same way; those were
  not run. Both zeros named (`in (0.0, -0.0)`) gives both, from the index,
  and so does a condition the rows are read for (`... + 0.0 = 0.0`). `!=`,
  `<`, `<=`, `>`, `>=`, `not in`, `group by` and `count(distinct ...)`
  gave what is right. It is silent and gives too few rows. 1.0.1 does the
  same. Planned for 1.0.3.
- **What a log has committed, once it made no commit for more than
  thirty days.** A table keeps a log's entry for thirty days after the
  log's last commit, and the next commit of another log takes it out
  after that, by its own server's clock: sooner where that clock runs
  ahead. (1.0.0 and 1.0.1 went by the commit's own time, which is the
  table's last update and a millisecond more where the clock says less:
  where that stood more than thirty days ahead, every commit took out
  every other log's entry, and a server of either beside still goes so.)
  The next opening of a log without its entry
  reads every segment in the log, and the rows of those that were
  committed and still in it are in the table twice. That is a server
  that was away so long with its log kept, or the log of a quiet table
  in a server that ran. No row is lost. It is so in 1.0.0 and 1.0.1,
  and it is known by reading the code, not by a run. "The name of a
  log" in docs/running.md says what there is to do.

## 1.0.1, 20 December 2026

What 1.0.0's notes planned for 1.0.1, and what was found and mended on the
way to it. There is a command-line client and an MCP server, an answer as an
Arrow stream, as CSV or as a Parquet file, a limit on what a workspace may
send, a sender told what was mended in its records, a request sent again
taken once by the server that took it, and Google Cloud Storage as a store.
Every role is started by the one command, `siglake`. It is built as 1.0.0
is, for Linux on arm64 and on x86-64, and the client alone for macOS as
well.

### Moving from 1.0.0

- **Move the compactors, and whatever runs `siglake merge`, to 1.0.1 before
  the servers or together with them.** Readers may be moved before or after.
  A compactor left at 1.0.0 beside 1.0.1 servers either merges nothing of a
  table or takes its copies of short attributes away for good, by what the
  files happen to hold; no order loses a row or gives a wrong answer.
- **A compactor beside servers that merge their own commits (`--take old`,
  the default) may show no merge at first.** Its merges are of files whose
  newest row is a day behind the table's newest (`--old-after-secs`), of
  late rows, and of what a server that has left did not merge, as in 1.0.0:
  of a table that has none of these it has nothing to do, in either release.
- **1.0.0's names are still taken**, each with the arguments it had:
  `siglake serve` for `siglake ingest`, `siglake-query serve` for what
  `siglake query` becomes, `make-table` and `make-workspace` for
  `create-table` and `create-workspace`. Nothing that starts a program by an
  old name has to change.
- **An overlay of 1.0.0's that sets the query container's `args` whole, and
  not its `command`, begins them with `query` where it began them with
  `serve`.** The manifests under `deploy/k8s` start every role by `siglake`,
  to which `serve` is ingest.
- **A log written by 1.0.1 is not read by 1.0.0**; 1.0.1 reads the log of
  1.0.0. Before going back to 1.0.0 on the same `--wal-dir`, stop the server
  in order, which writes its log out.
- **A scrape of a server with tokens sends a token for every workspace**
  (`"ask": ["*"]`) to keep the series that name workspaces and tables;
  without it the scrape is answered the server's own sums. So of a reader
  with tokens: the three series that name its tables, and `/stats`, `/held`,
  `/heap` and `/heap/allocator`.
- **A table written by 1.0.0 stays as it is**, and is read as it is. Its
  rows gain the copy of short attributes only where a merge writes their row
  group again, and a table 1.0.0 has merged keeps the row groups it was left
  with.
- **Some answers are not 1.0.0's.** A request of more than 1,048,576 rows is
  refused (413, over gRPC `RESOURCE_EXHAUSTED`) unless `--max-request-rows`
  says another number. A table that is not there is 404 with the kind
  `table`, where it was 400 with the kind `question`. `public` is a
  workspace's name like any other, and a reader is not started with a table
  named `public.x`. A connection of HTTP/2 to a reader may have 100 requests
  under way where it had 200.

What 1.0.0's programs did with the files of a 1.0.1 server, as it was run,
is under "Moving from 1.0.0" in [running.md](docs/running.md); each of the
answers that changed has its entry below.

### New

- **A command-line client and an MCP server**, commands of `siglake` itself
  ([docs/cli.md](docs/cli.md), [docs/mcp.md](docs/mcp.md)). `siglake sql`,
  `tables`, `describe`, `explain` and `status` ask a reader: the answer on
  standard output and nothing else there, a table on a terminal and CSV
  elsewhere, and the reader's JSON, lines of JSON, CSV, Arrow stream and
  Parquet file passed on as they arrive. Passing on two million spans (2.0
  GB as CSV) the client held under 5 MiB, and 11 MiB drawing them as a
  table; a small answer takes under 2 ms from start to exit. **An answer
  that was cut says so** on standard error, **a reply that ended short is a
  failure** and leaves no file, and **each kind of failure has an exit code
  of its own** and is one line of JSON where standard error is not a
  terminal. A token is the environment's, a file's or standard input's and
  never an argument's; profiles keep addresses and tokens in a file readable
  by its owner alone. Where something on the way drops HTTP trailers the
  client says what it then cannot know, and `siglake status` says whether
  they arrive. `siglake mcp` is a Model Context Protocol server on standard
  input and output: four tools that only read (the tables, a table's
  columns, a question in SQL, a question's plan) with limits on rows, bytes
  and time that a call may raise up to a most set where the server is
  started, a guide to the tables and the SQL as a resource, and failures as
  a tool's own result with their kind, in revision 2026-07-28 and the four
  before it. No request waits without end, what the client holds of a reply
  is bounded, and nothing of a reader's words or of a row that a terminal
  would act on is shown there as itself. A reader says its release to
  `siglake status` at `/api/v1/version`, and a reader of 1.0.0 at
  `/metrics`; a table that is not there is exit 18 with a kind of its own,
  from `describe` of any reader and from a question that names one where the
  reader says so itself. **The commands are in two programs**, both built
  from the crate `client/`. The full `siglake`, in the image and the
  tarball, has them beside the roles: they take none of a server's flags and
  end with the client's exit codes. They add 2.4 MB to it (34.0 MB to 36.4
  MB as a release strips it), and it takes OTLP in within 1% of the rate it
  did without them (3.79 against 3.83 million rows a second, the means of
  three loads of 300 million log records each, turn about, where one
  program's own loads differ by more than that). The client alone, for a
  person's own machine and an agent's, is the same commands and none of a
  server's, attached to a release as
  `siglake-client-<version>-<system>-<arch>.tar.gz` with its sha256: for
  Linux on arm64 and x86-64, linked with musl, one file of 3.8 MB and 4.4 MB
  that needs nothing else, and for macOS on arm64 and x86-64.
  `scripts/cli_check.sh` fails when one of its checks is not true: 395 of
  them with the full program as the client and 372 with the client alone,
  every form read back by pyarrow and Python's `csv`, each kind of failure,
  the profiles file, and the server asked by the official Python SDK's
  client and the MCP inspector's command line. **On macOS the client is
  built and asked its version, and no more**: the repository's checks at
  every push and the release's workflow build it on a Mac, for both of
  macOS's processors, and ask the one that Mac runs its version and a
  server's command. The crate's tests are not run there, some of them
  reading `/proc`, and `scripts/cli_check.sh` was run on Linux.
- **`GET /api/v1/version`** says the release and its commit as JSON, to a
  client that does not read `/metrics`.
- **An answer as an Arrow stream, as CSV or as a Parquet file**, asked for
  with `Accept` (`application/vnd.apache.arrow.stream`, `text/csv`,
  `application/vnd.apache.parquet`) and sent as its rows are read, as lines
  of JSON are: the reader holds a batch of it, and for a Parquet file 16
  MiB. Of a table of ten billion rows, an answer of 3.8 million rows is 464
  MB as an Arrow stream and sent in 0.12 s, where it is 717 MB as lines of
  JSON in 0.47 s; 487 MB as CSV in 0.48 s; 56 MB as a Parquet file in 0.73
  s. pyarrow and Python's `csv` read each back to the same rows
  (`scripts/sql_contract_check.sh`). CSV tells a value that is not there
  (nothing at all) from text that is empty (`""`). **What goes wrong after
  the first rows were sent ends the reply short** in these three forms,
  which have no place to say it: an answer is whole only if its reply ended
  as HTTP ends a body, which curl and every HTTP client tell. How many rows
  there were and whether the question's own `max_rows` cut them is said in
  HTTP trailers to an asker that takes them, and in a Parquet file's own
  metadata. **A request of HTTP/1.0 is not answered as CSV or as an Arrow
  stream** (400, of the kind `request`): a reply sent in parts ends there
  only where its connection does, so one cut short after its first rows
  would end as a whole one does. It is answered a line of JSON at a time, as
  a Parquet file, or whole. A proxy that speaks HTTP/1.0 upstream is to be
  set to 1.1.
- **One command for every role.** `siglake ingest` takes OTLP in (1.0.0's
  `siglake serve`), `siglake compact` compacts, and `siglake query` answers
  SQL (1.0.0's `siglake-query serve`), each with the arguments it had. The
  reader is still a program of its own, `siglake-query`, and the image and a
  release's tarball still hold the two files: `siglake query <arguments>`
  becomes `siglake-query serve <arguments>` in the same process, so `siglake
  query --help` is the reader's own help and what started it signals the
  reader itself. It looks for the reader's program beside itself and nowhere
  else, not along `PATH`: keep the two in one directory, as the image and
  the tarball have them. Nothing that starts a reader by its program's name
  has to change, and `siglake serve` is still taken as `siglake ingest` in
  this release. The manifests under `deploy/k8s` start every role by the one
  command, and their objects, ports, settings and metrics keep their names.
  `siglake --help` lists the three roles, then the commands that ask a
  reader (the client, above), then the commands for tables and the catalog;
  the tools that make and send test data are in the program still and are
  not listed. `siglake query --version` is the reader's own version. Two
  programs and not one, because they are built to end differently: a
  reader's question that panics fails alone, and ingest built so took 1.5%
  fewer rows a second for 1.6% more processor time.
- **`siglake create-table` and `siglake create-workspace`.** They are what
  1.0.0 called `siglake make-table` and `siglake make-workspace`, with the
  arguments they had and the same answers. The names of 1.0.0 are still
  taken in this release, and are in no help.
- **What a workspace may send a second**: a server given a file of limits
  (`--limits`, or `SIGLAKE_LIMITS`) holds each workspace to what the file
  says of it, in MiB of decompressed protobuf, in rows, or both, with as
  many seconds' worth at once as the file says after sending less. A request
  is taken while its workspace has anything left and what it takes beyond
  that is owed; while a workspace owes, its requests are answered 429 with
  `Retry-After` (over gRPC, `UNAVAILABLE`), before they are decompressed or
  counted. A workspace held to 200,000 rows a second and sent to as fast as
  it was answered was taken at that to within 0.4%, one held to 40 MiB a
  second to within 0.3%, and a workspace held to nothing was taken beside
  them at a million rows a second without a refusal. The file is read again
  when it changes, and a limit doubled under a load was followed in four
  seconds. `siglake_workspace_refused_limit` counts the refusals for each
  workspace. The limit is each server's own: one limit across several
  servers is not there yet. In Kubernetes, `deploy/k8s/components/limits`.
  `scripts/limits_check.sh` asks all of it of a server.
- **A sender is told what was mended in its records**, in OTLP's partial
  success. A request is acknowledged before its records are read, so what is
  mended in it (text that is not UTF-8, a field cut short, an id of the
  wrong length) is told with the answer to the sender's next request on the
  same connection for the same table: 200 with a partial success that
  rejects nothing and a message that says what was mended, as protobuf, as
  JSON, and in the response message over gRPC, once. The OpenTelemetry
  Collector (contrib 0.167.0), sending a file's line that was not UTF-8,
  wrote it to its log as a warning with `dropped_log_records: 0`
  (`scripts/senders_check.sh`). `siglake_partial_success` counts the answers
  that told. No record is read before its request is acknowledged for it:
  the decoder says what it mended in each request, and the answer to the
  next looks once. A request is still taken whole or not at all.
- **What is mended inside records is counted for each table.** A server of
  several tables says of each what it says of itself:
  `siglake_table_repaired_text`, `siglake_table_repaired_cut` and
  `siglake_table_repaired_ids`, labelled by workspace and table, so that
  whoever sends malformed records can be found by the table they send to.
- **A request sent again to the server that took it is taken once.** This is
  delivery exactly once for one server, and not across several: each
  remembers only what it took itself. A sender that had no answer sends its
  request again, and the server that had taken the first had its rows twice.
  A server now remembers what it takes, by a hash of the request's bytes
  once decompressed, its table and its `Idempotency-Key` header if it has
  one, for ten minutes at the least (`--remember-requests`; 0 for none) and
  through a stop or a kill: the write-ahead log keeps sixteen bytes beside
  each request, and those of committed requests are kept beside the log. A
  request it took before is answered 200 with a partial success that says
  so, and `siglake_sent_twice` counts it. A server killed six times under
  senders that sent again whatever was not answered held the 480,831,264
  rows acknowledged and none more, where one that remembered nothing held
  72,000 more than it had acknowledged (`scripts/once_check.sh`); the
  OpenTelemetry Collector (contrib 0.167.0), seven of whose answers were
  taken away on their way, sent each request again as the same bytes and was
  told each time (`scripts/senders_check.sh`). It costs about 1% of the
  ingest rate. **Each server remembers what it took itself**: a request sent
  again to another server of several is taken there. Two requests meant to
  be two that are the same bytes need an `Idempotency-Key` each; the load
  generator gives its requests one. **A log written by 1.0.1 is not read by
  1.0.0**: stop a server in order before going back.
- **Google Cloud Storage as a store.** A location that begins `gs://` is
  taken wherever one that begins `s3://` is: by the server, the compactor,
  the upkeep, the catalog and the reader. Its credentials are found as the
  store's client finds them: a service account's key, application default
  credentials, or the machine's own service account, which is the one that
  was run. On one machine in the bucket's region, with every table in the
  bucket: the SQL endpoint's contract on 1,000 million rows, the OTLP
  endpoints' (all 83 items), a table's own retention with a compactor beside
  the server, and two writers of one table with no catalog, where every
  version was one writer's. 100 million rows of the hard corpus were
  acknowledged at 3.5 to 3.7 million rows a second and 1,000 million at 3.1
  million, on 16 of Google's Axion processors. The store takes about one
  write a second to a name, so the two names every commit writes again are
  not waited for there and are sent no oftener than it takes them, each on
  the condition that the name still holds what the writer last saw there,
  and each saying on the object which version of which table it is: the
  store refuses a write that would come over another's, and the writer then
  asks for the name's head, reads no bytes of it and leaves a later version
  of its table. So among siglake's own programs neither name goes from a
  version to an earlier one whichever of two writers' writes lands last; a
  table made anew where another stood begins them again. A version with no
  file list, of a table with more than 200,000 files outside its gathered
  manifests, has the list's name written with no bytes and the word on the
  object that it holds nothing, where S3 and a directory have the name
  deleted: the store's client sends a delete with no condition, though the
  store would take one, and a delete could take a later list with it.
  Readers take that for no list, never for a
  table of no files, and none older than 1.0.1 meets it by `gs://`, which is
  new in this release; a 1.0.0 program that reaches the bucket by its
  S3-compatible endpoint says in a line that the list cannot be read and
  goes by the hint. Both names were read ten times a second through nine
  runs of two writers, and neither went back. A name that takes no write for
  a minute is said to be behind and counted, a program that ends waits once,
  ten seconds at the most, for what it has put off and says what it leaves,
  and `/stats` and `/metrics` count all of it (`rewrites_*`). In S3 and in a
  directory the two names are written as in 1.0.0, where nothing puts two
  writers' writes of them in order. Deletes go one object a request. Not
  run: credentials from a key file, and anything in GKE. See "Google Cloud
  Storage" in docs/running.md.
- **Requests made wrong on purpose, by the hundred thousand**
  (`src/malformed.rs`). A request with every field of its kind is cut at
  every length, has every byte changed a dozen ways and is changed sixty
  thousand ways drawn from a fixed seed, for logs, spans and data points, as
  protobuf and as JSON, every value of the JSON another value besides: what
  the door acknowledges is decoded to as many rows as it counted, every
  column of them valid, and nothing stops the decoder. A value nested
  300,000 deep is a row; as JSON it is refused.
- **The Collector's OTel-Arrow exporter is among the senders checked**
  (`scripts/senders_check.sh`): told there is no Arrow here, it sends OTLP
  over gRPC by itself, and its rows are the other exporters' rows.

### Changed

- **A question about a short attribute no longer reads the long ones beside
  it.** A map of attributes is one column of a data file, so the name of the
  model a span called was read by reading the conversation the span carries.
  Where long values (over 256 bytes) are most of what a record's own
  attributes hold, a file now keeps the entries with short values a second
  time, in a column of its own that is no column of the table, and a
  question that reads the map by keys alone reads that. On 518,900 spans of
  agent runs with 33 billion characters of text in their attributes, the
  twelve of twenty questions that read attributes by key, one of them
  through a window function, read 344 MiB of the store between them and took
  2.9 s, each asked of a reader just started, where of files without the
  copy they read 40 GiB and took 46 s (and 42 GiB and 368 s of the one file
  1.0.0's merges made of such spans); all twenty had the right answers every
  way. The table is 0.3 to 0.6% larger. A file has the copy only where it
  pays (some value long, the short entries at most a quarter of the map's
  bytes, the long values under at most 64 keys); a table whose attributes
  are short is written as it was (of the hard corpus, the 45 files both
  wrote of the same records are the same bytes) and loads as fast (300
  million rows six times each way: 3.92 and 3.95 million rows a second
  acknowledged at the median, and the loads of each further apart than
  that). A merge gives the copy to every row group it writes again, whatever
  files its rows came from, and a row group it copies as it is keeps what it
  had: rows written by 1.0.0 gain the copy where a merge writes their row
  group again, and are read from the map where it does not. Row groups of
  long values are seldom small enough to be written again: of the spans
  above as written without the copy and then merged, one row group of 71
  gained it (996 rows of 518,900). A merge whose file has the column
  measures the rows it writes again for a copy and keeps their short entries
  until the row group is whole, 32 MiB of them where nothing in it is long:
  1 to 3% of a merge's time on two tables of short attributes, and no memory
  that shows ([running.md](docs/running.md), "What a compactor holds").
  `SIGLAKE_SHORT_ATTRIBUTES=off` (that word and no other) is the way back,
  by the program it is set for: a server writes no copy, a compactor or
  `merge` gives the rows it writes again none and copies the rest as they
  are, and a reader reads none, which needs no file written again. The
  column and the footer entry that describes it are Siglake's own and may
  change ([sql-endpoint.md](docs/sql-endpoint.md), "Long values"); engines
  that read the table through Iceberg do not see them (DuckDB 1.4.5 and
  Spark 3.5.6 with Iceberg 1.9.2 read such a table of spans: the same rows
  and attributes, and no such column). **Move compactors and whatever runs
  `siglake merge` to 1.0.1 before the servers, or with them.** 1.0.0 knows
  nothing of the copy. Its compactor and `merge` refuse a merge whose files
  do not all have the same columns ("has a column the table has not") and
  leave the rows unmerged: files with the copy beside files without, and
  files that all have it where one is without a map of typed values the
  others have. Where every file of a merge has the same columns 1.0.0 merges
  them without a word and writes the rows again without the footer's entry:
  they are read from the map from then on, and do not get the copy back. No
  row is lost and no answer is wrong either way: all twenty questions were
  right of each such table by the readers of both releases, a 1.0.0 reader
  reads 1.0.1's files from the map, and DuckDB and Spark read what 1.0.0 had
  merged as they read the rest. What was run is under "Moving from 1.0.0" in
  [running.md](docs/running.md).
- **A merge leaves row groups of few rows and many bytes as they are.**
  1.0.0 put small row groups together by their rows alone: every row group
  of fewer than 65,536 rows that followed another was read and written
  again, as groups of 262,144 rows, whatever its bytes. Spans that carry
  what a model was asked and what it said are 7 kB each stored and 65 kB
  unpacked, and a server writes some 8,000 of them to a row group of 57 MiB,
  so the first merge of a table of them wrote every span again (116 and 126
  s, 57 processor seconds and 3.7 GiB held, where copying them takes 48 s, 5
  and 0.3 GiB) into row groups of 1.8 GiB stored and 16 GiB unpacked. A
  reader has a row group's column from the store in one request and unpacks
  it on one thread: a question that reads every span's attributes took 30 to
  50 s of the two row groups left of 518,900 such spans, with half a
  processor busy of sixteen, where it had taken 4 s before the merge. A row
  group is now small only when it is under 8 MiB stored as well, by what its
  file's footer says, and small ones are put together until they are 262,144
  rows or 32 MiB stored, whichever comes first; after a merge the same
  question takes 4 s, as before it. A fold of late rows into their days
  built each file of 262,144 rows whole in memory, 17 GiB of such spans, and
  is now full at 512 MiB of rows as well, as a worker's batch is. Rows
  stored at under 128 bytes each, as log lines are, are merged as they were:
  300 million lines of the hard test, loaded once and merged by 1.0.0 and by
  this, come to the same 28 files of 606 row groups, every file byte for
  byte the same. A table that 1.0.0 has merged keeps the row groups it was
  left with. **Not mended by this**: a merged table of such spans is one
  data file, and as measured here DuckDB 1.4.5's `iceberg_scan` of every
  span of it, one file of 3.5 GiB, took 77 to 105 s whatever the file's row
  groups were, where its `read_parquet` of the same file took 6 s and its
  `iceberg_scan` of the 70 or so files before the merge 7 s. A bound on a
  merged file's bytes would be the mend, and is not in this release.
- **The latest rows a filter chooses are found without reading every row
  group.** The twenty latest spans whose conversation holds a word are a
  sort that keeps twenty rows, over a filter that reads each row to choose
  it, over a scan. Once the sort holds twenty rows it tells the scan the
  time of the last of them: a row group that ends before that time is not
  read, and of an earlier row only what the sort goes by is. Two things kept
  that from happening before nearly every row group had been read. A filter
  that keeps few rows gathered them until its input was over, so the sort
  held nothing and had no time to tell; under a sort that keeps a few rows,
  a filter now hands on what it keeps of each batch at once. And the scan's
  row groups were not read in the order of their times; under a sort that
  goes first by the table's time they now are, the latest first or the
  earliest. A third thing would have kept it from happening where the
  question gives a range of `timestamp_ns` as well, to a time within a
  microsecond: a scan asks nothing of the rows of a row group whose
  statistics pass all it is asked, and it was asked the range, so the row
  groups wholly inside the range were read whole if their scan had begun
  them before the sort had a time to tell. The scan of such row groups is
  not asked a range that their own times answer. On 16 million spans of
  agent runs in 1,899 row groups, such a question took 3 s and read
  1.5 GiB of the store, asked of a reader just started, where it took 97 s
  and read 103 GiB. Other questions that keep
  the first few rows of a sort over a filter read less too. The row groups a
  scan has begun by then are still read whole, and the sort has a time to
  tell only once one stream of the scan has handed it as many rows as it
  keeps: a filter that keeps fewer than that of each stream's share of a
  table still reads every row group.
- **A join holds the side with fewer rows to read, whichever way round it is
  written.** A join holds one of its sides whole and is handed the rows of
  the other. DataFusion puts the smaller side where it is held, and holds it
  in one place only when it is small, but only for sides that say how many
  rows they have. A scan said so only when it gave every row of a table
  that was asked nothing. Asked a range of time, a comparison or a word, it
  said nothing, and a join was left as it was written: a table crossed with
  fifteen rows of values and written with the table first, as a count in
  each bucket of a histogram is, had the table's rows gathered into one
  stream and held, and the fifteen rows set against them on one processor.
  Such a scan now says how many rows it gives at the most: the rows of the
  row groups it is to read, or of those the rows an index chose. It is said
  as a figure that is not exact, with nothing of bytes or of any column, so
  no count and no least or greatest value is answered from it, and no limit
  is dropped for it. On ten billion metric points, on one m8gd.4xlarge (16
  processors, 64 GiB), the requests of a day in each of fifteen buckets, by
  route, from the histograms of one deployment took 2.6 s asked of a reader
  just started and 2.1 s asked again, where they took 57 s and 56 s; a
  quantile by route from the same rows, with window functions and two more
  joins, took 4.5 s and 4.1 s, where it took 113 s. The rows are the same.
  The reader held 10.3 GiB at the most over each, where it held 7.7 and
  8.8 GiB: the table's rows now come to the join on every stream of the
  scan. A join of two tables by a column holds the side that says fewer
  rows, in one place where they are reckoned fewer than 131,072 and dealt
  out by the column where they are not; it held the side written first. Of
  25.7 million rows joined to 2,120 and written first, the reader held
  3.6 GiB at the most where it held 8.8 GiB, and of the same rows joined to
  2.4 million, 3.7 GiB where it held 6.4 GiB, in the same time (7 s and
  3.3 s: reading the rows is what takes it). The side held is the one reckoned
  smaller, which is not always the smaller: what a scan says is before any
  comparison DataFusion makes above it, and DataFusion reckons that a fifth
  of the rows pass a comparison of text or of what a function gives (of a
  pattern, as few as a twentieth) and that every row passes one of
  numbers. A side of 8.6 million rows, every one of which passes a
  comparison so reckoned at a fifth, joined to 2.4 million is the side
  held, whichever is written first; the reader held 3.9 GiB where, with
  the smaller side written first, it held 2.9 GiB. What a join
  holds counts with what questions may hold together
  (`--questions-memory-mib`), as it did. Of sixteen other questions asked
  of the same points, two have other plans: a table crossed with 64 values,
  quick already (0.25 s), is quicker (0.18 s), and a join of two averages
  by pod holds one of them in one place, in the time it took (0.3 s). The
  other fourteen, and 41 questions asked of the hard corpus's ten billion
  log records, have the plans and the times they had, and every one that
  was answered has the same rows.
- **OTLP as JSON is rewritten as protobuf at twice the rate.** One processor
  takes 339 MiB of JSON a second where it took 164: a message is written in
  place after room left for its length, a key is found by a name made at
  compile time, and the body's UTF-8 is checked once.
- **A request sent as JSON is kept compressed in the write-ahead log.** It
  was kept as the protobuf it was rewritten to, uncompressed, and a server
  taking JSON at its full rate wrote some 900 MB a second to its log: the
  log's disk held the load before the processors did. Compressed with zstd
  by the thread that takes the request, the log of the hard corpus's load is
  written at an eighth of that. On a machine with a local NVMe disk the hard
  corpus's log records sent as JSON are taken at 1.59 million rows a second
  where they were at 1.10 million, and spans at 3.5 million where 3.0
  million; data points, which the disk did not hold, at 3.7 to 3.8 million
  where 3.9 million, for the compressing. On a slower volume the log held
  more and the gain is larger. `siglake_wire_bytes_in` counts a JSON
  request's body as it arrived, where it counted the protobuf's length.
- **Protobuf that its sender does not compress is kept compressed in the
  write-ahead log too**, over HTTP and over gRPC. It was written as it
  arrived, at some 900 MB a second whatever was sent, and the log's disk
  held such a load with half the processors idle. On a machine with a local
  NVMe disk, the same requests sent plain: the hard corpus's log records at
  2.50 to 2.65 million rows a second where they were at 1.10 million, spans
  at 5.2 to 5.4 million where 2.9 to 3.0 million, data points at 5.4 million
  where 4.1 million, with the log written at 150 to 230 MB a second. The
  load generator sends a payload file's requests so with `--plain`.
- **A request is held to a number of rows**, 1,048,576 unless
  `--max-request-rows` says another; one of more is refused whole (413, over
  gRPC `RESOURCE_EXHAUSTED`). A row takes a server memory whatever it says,
  144 bytes as a log record, 192 as a span and 270 as a data point, where a
  record that says nothing is two bytes of a request: 256 MiB of them arrive
  as 25 kB under zstd and were 18 to 34 GiB of memory to a server that had
  acknowledged them, again each time it read its log back. A shard's segment
  goes to the workers at as many rows too, whatever its bytes. Found by the
  requests made wrong on purpose (under New).
- **With tokens, an ingest server's `/metrics` names workspaces and tables
  only to a token for every workspace.** The series labelled by workspace
  and table (`siglake_table_requests`, `_records_in`, `_bytes_in`,
  `_wire_bytes_in`, `_repaired_text`, `_repaired_cut`, `_repaired_ids`) and
  `siglake_workspace_refused_limit` were said to anyone who could reach the
  port, tokens or not: who sends to one workspace could read which others
  send, how much, and how often they are refused. On a server started with
  tokens they are now for a token that may ask of every workspace (`"ask":
  ["*"]`), which is the one a reader takes for what it says of itself; a
  scrape without it is answered the server's own sums and one comment line
  that says what is left out. **A scrape of a server with tokens has to send
  that token to keep these series** (`authorization` with `credentials_file`
  in the Prometheus job, as for the readers). Without tokens nothing
  changes.
- **What a reader says of itself at length is for a token for every
  workspace**, on a reader that has tokens: `/stats`, `/held`, `/heap` and
  `/heap/allocator` name every workspace's tables, and are 401 or 403 as a
  question is without `"ask": ["*"]`. `/readyz`, `/metrics` and
  `/api/v1/version` stay open, and without tokens all of them are. Of
  `/metrics`, the three series that name each table
  (`siglake_query_table_version`, `_rows`, `_files`) are said to such a
  token alone on a reader that has tokens: a scrape without one is answered
  as before, without them, and a comment line says so. `/held` and the two
  of the heap are worked out on a thread of their own, one at a time, so
  that two askers of them do not have both of the threads that take
  requests.
- **A table that is not there has a kind of its own**: 404 with the kind
  `table`, where it was 400 with the kind `question`. A statement that would
  change something is 400 with the kind `question`, asked or explained,
  whether the table it names is there or not.
- **A reader is not started with a table named `<workspace>.<table>`**:
  `--table public.x=...` was taken by 1.0.0 for a table `x`, `public` being
  what DataFusion calls the schema its own tables were in, and any other
  name with a dot failed with DataFusion's words. With `public` a
  workspace's name like any other, a name with a dot is refused at start
  with a sentence that says why: a table the reader is started with is named
  by one word, and a workspace's tables are the catalog's.

### Fixed

- **Five mends to the write-ahead log**, the earliest first. Each closes a
  way for a request's rows to come into the table a second time.
  - **A segment committed before its file was made is not read again at the
    next start.** A segment's rows go to the table from memory, and the
    thread that writes the log can be held in its syncs for as long as the
    log's disk takes. Where that was longer than a segment's way to its
    commit (a volume that stalls for seconds, under a server of many
    tables), the commit found no file to delete; the thread made the file
    and wrote the segment to it when the disk came back, and nothing deleted
    it then: the next start read it into the table a second time. 1.0.0 did
    so too. Such a file is now its writer's to delete once it has written
    it, and until then every commit goes on naming the segment as one that
    is not to be read. A commit now waits for the log (the next of these),
    so none comes before its file is made; `siglake_wal_files_let_go_late`
    counts the files whose commit came while their writer still had them,
    which the writer then deletes: none while the log's disk keeps up.
  - **Nothing is committed that the log does not hold.** A segment's rows go
    to the table from memory, and where the log's disk stalled for longer
    than a segment takes to its commit, rows were committed whose requests
    the log had not yet written and whose senders had not been answered. A
    server killed then had the rows in its table and neither the request in
    its log nor what the request is remembered by, and took the request a
    second time when its sender sent it again: it was in the table twice,
    with requests remembered as without. 1.0.0 did so too. A commit now
    waits until the log holds the last request of the rows it commits,
    synced where the log syncs: where the disk is well that is long past,
    and where it stalls the commits wait with it.
    `siglake_commits_waited_for_log` counts those that waited.
  - **A segment whose file could not be deleted is named until it is.** A
    commit names the segments whose rows it puts in the table, so that a
    start does not read their files, and the commits after it name them no
    longer, the files being deleted. Where a delete failed, or the sync of
    the directory after it (a volume that returns an error, or has gone
    read-only), the file stayed, or could be shown again by a machine that
    stopped, with no commit naming it: the next start read its rows into the
    table a second time. 1.0.0 did so too. Such a file is now named by every
    commit that follows until it is known to be gone, and its delete is
    tried again with each; a start that cannot make its own deletes last
    stops.
  - **What a start reads back of the log is synced before it is replayed.**
    A server killed between writing a request to its log and syncing it
    leaves the request in the file as memory holds it, not yet on the disk,
    and its sender unanswered. The next start read it and committed its
    rows; had the machine then lost power before what the request is
    remembered by was kept, the request was on the disk nowhere, and sent
    again it was taken a second time. A start now syncs each file of its log
    before it replays any of it, and one that it cannot sync stops the
    start.
  - **A segment whose requests could not be remembered beside the log stays
    in the log.** What a commit's requests are remembered by is written to a
    file beside the log before the log's files are let go of. Where that
    could not be written (a volume that returns an error, or is full) the
    commit said so and let the files go all the same: their frames were the
    one other place those requests were known from, and a server that
    started next took them again when they were sent again. The files now
    stay, named by every commit that follows so that no start reads their
    rows again, and the keeping is tried again with each commit; a server
    that starts keeps them from the files before it deletes them, as it did.
- **`siglake loadgen` says what the server refuses, and fails.** Over gRPC
  1.0.0's sender took `RESOURCE_EXHAUSTED`, which is what a server answers a
  message over its limit (`--max-grpc-message-mb`), for "send again": it
  sent the same messages again and again without end, counted no error,
  printed `sent 0 rows/s ... errors 0` every second and wrote no record,
  while the server counted each refusal (`rejected`). Over HTTP it counted
  the refusal (413), said the first of all, and ended as a command that
  succeeded. A refused request is now counted (`errors`, and `refused` with
  each status and the server's words in `refusals`), said once for each kind
  of answer, and not sent again, over gRPC as over HTTP. A sender that has a
  whole round of its file refused with nothing taken between, or a thousand
  requests of a longer file, stops there. A load in which a request was
  refused or never answered, or a connection was lost, ends as a command
  that failed, after its record is written. `RESOURCE_EXHAUSTED` is sent
  again only where the answer holds a `RetryInfo`, as OTLP has it. The
  server is as it was: it tells the sender why in the answer and counts the
  refusal, and writes no line of its log for a refusal of any kind.
- **`siglake loadgen` says when it is told to send again, and gives up in
  the end.** A request answered 429 or 503 (over gRPC `UNAVAILABLE`, or
  `RESOURCE_EXHAUSTED` with a `RetryInfo`) is sent again until the server
  takes it. 1.0.0's sender did that without end, past `--seconds` too, and
  said nothing of it: sent to a server that never took the request it ran
  until it was killed, and wrote no record. Each kind of such answer is now
  said once, with the wait the server asked for where it named one, and
  counted in the record (`send_again`, beside `retries`). Once a load's time
  is up, and throughout a load without `--seconds`, a request that has been
  sent again for two minutes is given up (`--send-again-secs`; 0 is without
  end, as it was): it is counted (`given_up`, and among `unanswered`), no
  other request is started, and the command fails after it has written its
  record. While a load's time runs no request is given up, and a server that
  takes the request within the two minutes loses nothing, as before. The
  sender waits as it did before it sends a request again, 20 ms to a second,
  and not for as long as the server asks (`Retry-After`).
- **`siglake loadgen --wait-merged` waits for the merges.** A server begins
  the merges of a table gone quiet thirty seconds after its last commit
  (`--merge-quiet-secs`). 1.0.0's sender returned as soon as it saw no merge
  under way, which after a load is the moment of the commit, before those
  merges had begun; and when merges were under way for fifteen minutes it
  stopped waiting, said so in one line, and ended as a command that
  succeeded. Whoever stopped the server when the sender returned was left a
  table that had not been merged. The sender now returns once the server's
  `/stats` has shown no merge under way and none waiting, with no rows
  committed for longer than the server's quiet wait and no merge ended for
  two commit intervals and five seconds; a server says its quiet wait in
  `/stats` (`merge_quiet_ms`, and `siglake_merge_quiet_ms` in `/metrics`),
  and one that does not is taken to have the default. It waits an hour at
  the most where it waited fifteen minutes (`--wait-merged-secs`), and
  `--wait-committed` ten minutes as before (`--wait-committed-secs`). A wait
  that runs out is said on standard error and in the record (`settled` or
  `committed` is false), and the command fails; 1.0.0 ended as a success
  after either. `--wait-merged` without `--wait-committed`, which waited for
  nothing, waits for the commit first, and a sender asked to wait whose
  server does not answer `/stats` says so before it sends anything. In the
  record `merged_seconds` is what it was, the merges that were due while the
  load ran; `settled_seconds`, `settle_wait_seconds` and
  `merges_while_waiting` are new, and the record's counts of the server's
  merges are of the table at rest. A load sent with `--wait-merged` takes
  some 45 seconds longer than it did, on a server's defaults, and as much
  longer as the merges take.
- **A merged file of more than 156.25 GiB is stored.** A merge that reads
  its sources from the store sends the file it makes in parts of 16 MiB and
  its index in parts of 8 MiB, and S3 and Google Cloud Storage take 10,000
  parts of an upload: no merged file could be more than 156.25 GiB, nor its
  index more than 78 GiB. A merge is chosen by its rows and not by its
  bytes, so one whose file would be larger was begun all the same: it copied
  until the store refused the 10,001st part (`InvalidArgument: Part number
  must be an integer between 1 and 10000`), gave up what it had sent, and
  was begun again as soon as the wait after a failure was over (half a
  second, 30 s at the most), without end. The table lost nothing, every row
  staying in the file it was in; its merges were never at rest, those files
  were never merged, and each try read and sent 156 GiB for nothing. 1.0.0
  sends in the same parts, by its source. Found on a table of 16.2 million
  spans that carry what a model was asked and what it said, written with LZ4
  for the long text by a writer under trial: a merge of three files of 11.6
  million spans and 207.8 GiB (19 kB a span stored) copied for 35.6 minutes,
  was refused and began again, four times over before its server was
  stopped. The like merge in a table of the same spans as a server writes
  them by default (zstd, 7.3 kB a span stored) was of 13.9 million spans and
  made a file of 94.4 GiB, three fifths of the limit: that is measured too.
  **Whom it could meet** is arithmetic from the rules, and no such merge was
  run. A merge behind ingest takes commits of under 5 million rows until
  they come to 10 million (`--merge-target-rows`), so comes to under 15
  million rows, which pass the limit at 11.2 kB a row stored. A merge of
  files of days long past, a server's or a compactor's, comes to 40 million
  rows of one day and to as many as 60 million (`--merge-old-target-rows`,
  `--old-target-rows`), which pass it at 4.2 kB a row and at 2.8 kB: of
  those spans as written by default, 23 million of one day.

  The parts are now as large as a merge's sources ask. They are the parts
  they were while 10,000 of them hold twice the sources' stored bytes; past
  that (sources of over 78.125 GiB, or indexes of over 39 GiB) each part is
  a ten-thousandth of twice the sources' bytes, so that the file goes in
  10,000 parts or fewer whatever it comes to up to twice its sources, and no
  part is larger than the 524.3 MiB that hold the largest object a store
  takes, 5 TiB, in 10,000. A merged file is its sources' row groups copied,
  the same bytes, and the small ones written again, which can come to more:
  should a file outgrow its parts all the same, the merge stops at the
  10,000th of them, before the store refuses anything, and is made again
  once in parts of 524.3 MiB, which nothing a store takes outgrows. Larger
  parts are sent fewer at once, two at the least, so what a merge holds of
  rows stays within the 160 MiB it was for sources of up to 117 GiB, and is
  64 MiB and four parts past that: 310 MiB for sources of 300 GiB, 903 MiB
  for 1 TiB, 2.1 GiB at the most. What a merge was counted to hold left out
  a part: the one its sender had taken from the writer while there was no
  room to send it, 16 MiB then. A part is now taken once there is room, and
  a merge holds what is said here. A merge of sources under 78.125 GiB is
  sent in the parts it was. Not mended by this: a merged file is still
  bounded by its rows alone ("Not in it yet").

  Measured, one run: the merge that had failed, made of the same three files
  by a compactor with this change, sent its file of 207.8 GiB in 5,001 parts
  of 42.56 MiB, two at once, in 45.6 minutes: 77.8 MiB/s and 4,237 spans a
  second, where the tries that failed copied at 74.9 MiB/s in parts of 16
  MiB, four at once. Its index of 30 MiB went in 4 parts of 8 MiB, as it
  would have. The compactor's process held 700 MiB at the most, of which the
  rows on their way are counted at 234 MiB; what the same merge holds in
  parts of 16 MiB was not measured. The table had 16,165,160 spans before
  the merge and after it, and a reader gave the same answer to a search of
  every span's long text before and after, in 249 s both times.
- **A token is held to its workspaces by what a question's plan reads, as
  well as by the names in its words.** Every table a plan reads, in a
  subquery as well, must be of a workspace the token may ask of, or the
  question is 403 with the kind `token`: asked, explained or described.
  1.0.0 read only the words, and in 1.0.0 `public.logs` named the `logs` a
  reader was started with, which is the default workspace's, by DataFusion's
  own name for where a session's tables are: a token for a workspace named
  `public` was answered it, and nobody could ask of a workspace of that
  name. **`public` is now a workspace's name like any other**, and the
  reader's own tables are in a schema named as their workspace is: a table
  of the default workspace is the same one named alone and as
  `default.<table>`, the one the reader was started with if it has one of
  that name and else the catalog's (in 1.0.0 `default.logs` was only ever
  the catalog's, and a table of the default workspace that the reader was
  not started with could not be named alone).
- **An answer's `stats` say nothing of a table the question did not read.**
  They are what the reader counted while the question ran, and in 1.0.0 that
  was said of every table the reader had read and with the reader's own
  sums, to whoever asked: a token for one workspace, asking anything that
  took a while, was told the names of other workspaces' tables and what
  other askers read of them meanwhile. The figures of tables are now those
  of the tables the question's plan read, and `file_list` is of those, and
  is left out of a question that scanned no table, where 1.0.0 said `true`.
  A reader of one table says that table's counts by their names alone
  (`files_asked`), as 1.0.0 did, to an asker who may be told of every
  workspace; to one whose token is for some workspaces it now says them with
  the table's name before them (`logs.files_asked`), as a reader of several
  tables does. The reader's own sums (`gets`, `bytes`, the waits, `reads`,
  the counts of slow requests, `kept_*`, `longest_*`) are left out for a
  token that is not for every workspace, whose `stats` have `left_out` to
  say so; a token for every workspace, and a reader without tokens, are told
  them as before. The figures are still counted by the reader and not by the
  question.
- **A question waits for, and is failed by, only the tables it reads.** A
  table first read from its list of files is looked at once more for a later
  version, and every question waited for that look and was told if it
  failed, of whichever table it was: a question of one workspace could wait
  for a table of another, and be told of its store. A question now settles
  the tables its plan reads.
- **A question given up for memory is told so in the reader's words, of its
  own and of every question's only if it may be**: what it asked for, for
  which of its steps, and that the reader's questions may hold no more
  together. The most they may hold and what they hold now, which count every
  asker's questions, follow for a token for every workspace and on a reader
  without tokens, and are left out for a token for some workspaces. 1.0.0
  passed on DataFusion's own words, which list the operators that hold the
  most and the expressions each works on, whoever's questions they are of.
  That list is in the reader's log.
- **A fault of the reader's own is told in the reader's words.** A task that
  ended without its result, as one that panicked does, was told to the asker
  as it describes itself, the panic's own text with it; that text is now in
  the reader's log, and the asker is told that the reader failed (500, of
  the kind `failed`).
- **What the reader keeps of files is kept by store and path.** The ranges
  kept in memory (`--storage-cache-mb`) were known by an object's path
  alone, so two tables in two buckets with an object at the one path would
  have been answered each other's bytes. **The names of workspaces asked of
  and not there are not remembered for ever**: no more than 256 of them
  beside those that have tables. **A call of `range(...)` or
  `generate_series(...)`** no longer reads a table of that name that the
  reader was started with.
- **A reader stays answerable under a question that has every processor.**
  Health, metrics, and the taking and refusing of questions are done by two
  threads of their own, on which no question runs. On 16 processors
  `/readyz` and `/metrics` answer in 0.015 s at the slowest under a sum over
  a cross join, where `/metrics` took 5 s, and under a join by nothing but a
  pattern, where `/readyz` was not answered for as long as the join ran. In
  Kubernetes a reader that does not answer `/readyz` is taken out: one
  asker's question took a reader from everyone.
- **A question is ended when its time is over and when its asker has gone,
  before its first row as after it.** The time is told no later than a tenth
  of a second after it is over, by the threads that take requests if the
  question's own have not said it: a join by a pattern given 2 s was told
  after 36 s, and is told after 2.03 s. A question whose asker closed the
  connection before its first row ran to its end (7.7 s of a sum that takes
  8 s, and the join for as long as it ran); it is ended and its processors
  given back within 0.05 s. For that a join gives its processor up each
  thousandth of a second while it works through pairs of which none passes,
  which DataFusion's joins do not by themselves: no sooner than one row of
  the side it probes with has been set against all that is held of the
  other, which is the least a join can be handed. A join by a condition
  alone of which no pair passes is slower for it, being handed a row or a
  few at a time: 100,000 numbers against 100,000 took 1.1 s with every
  processor until it was done, and takes 8.2 s, with another asker's small
  question beside it answered within 0.1 s where it waited the 1.1 s. The
  same join with every pair passing takes 4.5 s where it took 4.6 s (the
  other asker waited 4.4 s and is answered within 0.06 s), and a join by
  equal columns is as it was. And what a sort, groups and a window hand on
  is counted as what is read from a table is: a window over 120 million rows
  in order ran 11 s past its time, and gives its processors back within 0.25
  s. **What is finished first** is a step over rows held in memory that is
  not made of batches: the first rows of an order asked for with a large
  `LIMIT` or `OFFSET` (3.4 s for 10 million rows), groups made into columns
  (3 s for 200 million groups), the table a join probes (0.25 s for 150
  million rows). Its time is told when it is over all the same
  (`scripts/reader_limits_check.sh`).
- **An asker that reads nothing of an answer does not keep its question.**
  An answer sent as its rows are read waits for its asker, and its
  question's time is now watched whether the asker takes anything or not:
  when it is over the question's place among those answered at once, its
  memory and its reads are given back, and 30 s after that what the reader
  holds of the reply is let go of and the connection closed: one of HTTP/1
  then, and one of HTTP/2, which may carry other questions, when every
  request under way on it is such a reply or more than 16 are. A connection
  of HTTP/2 is now asked every 20 s whether its peer is there and closed if
  no answer comes within 20 s more, and may have 100 requests under way
  where it had 200. How a question ended is said once and counted as it was
  said: an answer sent whole is written out within its time and counted as
  given only if it is the reply, and an answer whose rows were all read in
  time ends with its count of rows however late its asker takes the last of
  it.
- **A reply is whole only if the reader said so.** An answer sent as its
  rows are read ended as a whole answer does whenever its reading ended,
  however that came about: one that ended by a fault of the reader's own,
  after its first rows were sent, left CSV, an Arrow stream or lines of JSON
  that looked whole and were not. The reading now says when the answer's
  last bytes are sent, and a reply without that ends short in CSV, Arrow and
  Parquet, which a client sees as a transfer that failed (`siglake sql` ends
  with `incomplete`, exit 13, and leaves no file), and with a last line of
  the kind `failed` in lines of JSON.
- **`EXPLAIN` is of a question that reads rows**: `EXPLAIN` of `SHOW`, of
  `DESCRIBE` or of another `EXPLAIN` is 400 with the kind `question`. 1.0.0
  planned them, and so explained a `SHOW` that it refuses when asked.
- **A token that may only send is refused every question** (403), where it
  was answered one that names no table (`select 1`). **A question of rows
  SQL makes itself** (`generate_series`) is answered for any token that may
  ask, where it was refused unless the token might ask of the workspace
  `default`: a name is taken for such rows only where it is called, as one
  word without quotes, in every place the question has it. **A table first
  read a commit behind** is brought to the newest by the question after it
  even when the first was ended while it waited to hear of a later version.

### Not in it yet

- **One limit across several servers.** What a workspace may send is each
  server's own limit.
- **One memory of requests across several servers.** Delivery exactly once
  is for one server: a request sent again to another server of several is
  taken there.
- **A part of a request refused.** A request is taken whole or not at all,
  and a partial success rejects nothing.
- **OTLP's Arrow protocol.** A sender of it is told there is none here and
  sends OTLP over gRPC.
- **The MCP server over HTTP.** `siglake mcp` is on standard input and
  output.
- **A bound on a merged file's bytes**, for a table of long values merged
  into one data file ("A merge leaves row groups of few rows and many bytes
  as they are", under Changed).
- **On Google Cloud Storage**, not run: credentials from a key file, and
  anything in GKE.
- **On macOS**, the client's tests and `scripts/cli_check.sh`.

## 1.0.0, 18 December 2026

Siglake 1.0 is a new codebase. Nothing of Siglake 0.x is kept compatible:
not its tables, endpoints, settings or upgrade path. The 0.x source and its
changelog are at the tag `v0.5.0`.

Built for Linux on arm64 and on x86-64; the image's name is a list of the
two, and a machine pulls its own. Measured in AWS against S3; the figures
are Graviton's (arm64) unless they say otherwise.
The x86-64 programs are built for the level `x86-64-v3` (AVX2, BMI2 and
FMA: Intel's processors since Haswell of 2013, AMD's since Excavator of
2015) and say so on an older one; the arm64 programs run on any ARMv8.

### In it

- **Ingest** (`siglake serve`). OTLP over HTTP, as protobuf or JSON, and
  gRPC on one port, bodies plain, gzip or zstd. A request is acknowledged
  once it is synced to a write-ahead log, and an earlier run's requests are
  read back from the log at start. Servers share nothing: any of them takes
  any request, and each commits to the table by itself. What the endpoints
  take and answer is written down in `docs/otlp-endpoint.md` and checked as
  written, and the OpenTelemetry Collector's own exporters have been run
  against it. A request's framing is checked before it is acknowledged;
  what is malformed inside a record is mended and counted at `/metrics`
  (`siglake_repaired_text`, `siglake_repaired_cut`, `siglake_repaired_ids`).
- **Logs, traces and metrics through one server.** The endpoint says the
  kind, the header `siglake-workspace` the workspace, and the rows go to
  that workspace's table of the kind; `siglake-table` names one table
  instead. Tables are in the OpenTelemetry shape: a column an OTLP field,
  attributes as maps, a value kept in the type it was sent as.
- **Indexes built during ingest**, a file beside each data file: every word
  of a log record's text, in any script, with its rows and places; the
  service, severity and scope columns; each row's minute; the rows of each
  trace; and attribute values (the resource's and the scope's for logs and
  spans, every attribute's for metrics).
- **Compaction** (`siglake compact`) apart from ingest: merges that read
  their sources and write their file by parts, with a scratch disk in place
  of memory; a workspace's tables dealt among several compactors; rows that
  come late folded into their days; old versions and unnamed files taken
  out of the store.
- **Retention kept with the table** (`siglake retention`, or when the table
  is made), carried out by whichever program keeps the table.
- **Query** (`siglake-query serve`). SQL (DataFusion) at `POST /api/v1/sql`
  over tables of all three kinds, with full-text functions (`word_terms`,
  `word_any`, `word_prefix`, `word_pattern`, `word_phrase`) answered from
  the indexes. The endpoint's contract is written down in
  `docs/sql-endpoint.md` and checked as written: the answer whole or a line
  at a time, limits on a question's size, time, rows and memory and on
  questions at once, a kind for every reply that is no answer, and the
  tables there are at `GET /api/v1/tables`.
- **A catalog in Postgres** (`SIGLAKE_CATALOG`), in the tables Iceberg's
  JDBC catalog keeps, so other engines open a table by name. A single table
  needs none and is kept by its own directory.
- **Tokens** (`--tokens`): who may send to a workspace and who may ask of
  it, read again when the file changes.
- **Kubernetes manifests** (`deploy/k8s`): ingest a StatefulSet with a
  volume a pod for its log, compactors and readers Deployments, each scaled
  apart and by its own measure.
- **Every program says which release it is**: `--version`, and
  `siglake_build_info` / `siglake_query_build_info` at `/metrics`.

### Measured

See `docs/benchmarks.md` for every figure and how to measure it again.

### Not in it yet

Planned for 1.0.1:

- The command-line client and the MCP server, made anew.
- An answer in a form other than JSON.
- Rate limits for a workspace: what it may send a second.
- Partial success of a request: what was mended in a record told to its
  sender, and counted for each table as it is for the server today.
- Delivery exactly once. Today a request sent again after a crash may be
  in the table twice.
- JSON taken faster: its cost measured beside protobuf's on a whole server,
  and OTLP's Arrow protocol looked into.
- More checks of what a server does with a malformed request.

Planned for 1.0.2:

- A query language for metrics, which are asked in SQL today.
- A live tail.

Further out:

- Deletes by query. Whole files past a table's retention are dropped.
- Limits a token, and what a workspace's questions may take of a reader.
- A question divided among several readers.
- Any store but S3 and Google Cloud Storage.

### From 0.x, not in 1.0

The command-line client and the MCP server come back in 1.0.1 and a live
tail in 1.0.2, as above. Further out: the events table and what reads it
(the SigNoz integration, the saved questions of the connectors), reading
the write-ahead log from outside and the stream of Arrow batches for
detection, Elasticsearch bulk in, the Jaeger API, managed indexes with
typed mappings, SQL as jobs and the audit table, OIDC and tokens that
expire, bulk import of Parquet, the operator, the Helm chart, the alerts
and the Grafana dashboard.
