# Files written by published releases

Each directory is named for a release, and holds what the programs of that release wrote when they were sent two
batches of 400 log records: `a` is a data file and its index as the server left them, and `merged` is that file and
the second batch's put together by the release's own `siglake merge` with `--merge-small-group-rows 0`, which copies
the row groups as they are. The records have attributes of every type, their own, their resource's and their scope's.

They are here for `the_files_of_published_releases_are_asked` in `src/provider/attributes.rs`, which asks each of them
which attributes it has. A release is added by adding its directory.
