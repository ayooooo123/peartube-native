# Jobs across an engine restart (app #936): port notes

`JS_REF` `631377a15` pairs app #919's `1bec41660` with app #936. Its nine jobs contract files
match #936 at `98c65d344`; its cast and Soulseek files match `1bec41660`.

## What the port does

- Each save provider (YouTube, SoundCloud, Rumble) keeps its jobs in `<storage>/<name>-jobs.json`
  through `save_jobs::JobStore`. The file has the app's format (`{ version: 1, jobs: [...] }`, each
  entry the job's view plus its `request`), so the app and the port read each other's lists.
- The list is written when a job's state changes, not on byte progress. At the close, the list is
  written and frozen before the running saves end: the next start finds them as they were and runs
  them again (`resume_saves`) with the same id and `created` time.
- A save that was placing its files at the close ends `failed` with the app's reason and does not
  run again. A save whose list cannot be written just before its first file moves fails with "The job
  list could not be saved, so no file was moved." and moves nothing.
- A change that a request makes holds only once the list is written. A new save, a Cancel or a
  removal whose write fails is an error (503, "The job list could not be saved, so the save was not
  started / the job was not cancelled / the job was not removed. Try again.") and the jobs stay as
  the file has them: the job is not added, or runs on, or stays listed. `JobStore::hold` and
  `JobStore::cancel` keep the list locked from the change to its write, so no other write lands
  between them.
- While the engine closes (the list is frozen), every such request fails with 503 ("The app is
  closing, so … Try again once it has started.") and changes nothing: the file keeps the job as it
  was at the close, so the next start runs it again.
- A save that ends while the list cannot be written shows what the next start makes of the file
  (`settleUnsaved`): a done save that the file still has importing fails ("The files were placed,
  but the job list could not be saved. …") and its request answers 503; a failed save that the file
  still has runnable says that the next start runs it again.
- `DELETE /v1/jobs/<id>` answers that 503 with the reason; the `jobs.delete` peer command fails with
  it.
- `MirrorHost::startup` runs each provider's interrupted saves first, before the channel backfill
  and the folder import. The relay sets its mirror slot at `onstarting`, so `GET /v1/jobs` lists every
  provider's jobs while the startup runs.
- `GET /v1/jobs` and the `jobs.list` peer command answer `complete`: false while no plugin host is
  open.

## Deliberate differences

| Area | App | Port | Why |
| --- | --- | --- | --- |
| `jobs.list` shape | `{ jobs, complete }`, provider jobs merged into `jobs` | `{ jobs, providerJobs, complete }` | The split shape predates #936; Android's loopback reads both lists. |
| Slow-backfill rows | The interrupted save is listed and not ended while the backfill is held | The same, and the save also downloads again while the backfill is held | This shows that the saves resume before the backfill. Without it, the Soulseek row would pass on the old port, which already lists Soulseek jobs during the startup. |
| `/v1/jobs` row | The test holds the fake node's `syncLocalChannel` | `relay::tests` holds the startup through a `#[cfg(test)]` seam (`mirror::startup_hold`) | The relay's own node has no backfill hold. |

## Evidence

- `tests/acquire_mirror.rs` (`write_stall`): one row per job kind for a restart in the middle of a
  transfer and for a slow backfill, a save that was importing at the restart, and a failed list
  write before the import.
- `tests/acquire_mirror.rs` (`write_stall`), app #936 r2: a Cancel whose write fails (one row per
  save provider; the restart runs the job again, a written Cancel ends it for good), a removal and a
  new save whose write fails, a failed save and a done save whose end cannot be written, each
  checked against the next start. For every save provider, a Cancel during the close leaves both
  saves to finish after restart; a frozen list refuses a new save and keeps a finished one.
- `relay::tests::the_job_list_is_complete_while_the_plugin_host_starts`.
- `fixtures/http-reference.json`: `GET /v1/jobs` answers with `complete`.
