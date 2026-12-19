# Jobs across an engine restart (app #936): port notes

`JS_REF` `1f3eee36b` pairs app #919's `155523e95` with app #936. Eleven jobs contract files
match #936 at `b238cd13f`; `src/index.js` and `src/providers/soulseek.js` include both parents'
changes. The cast files and `native.lock` match `155523e95`.

## What the port does

- Each save provider (YouTube, SoundCloud, Rumble) keeps its jobs in `<storage>/<name>-jobs.json`
  through `save_jobs::JobStore`. The file has the app's format (`{ version: 1, jobs: [...] }`, each
  entry carrying the private `request` and `accountKey`), so the app and the port read each
  other's lists. Neither field is in a public job response.
- The list is written when a job's state changes, not on byte progress. At the close, the list is
  written and frozen before the running saves end: the next start finds them as they were and runs
  them again (`resume_saves`) with the same id and `created` time.
- A save that was placing its files at the close ends `failed` with the app's reason and does not
  run again. A save whose list cannot be written just before its first file moves fails with "The job
  list could not be saved, so no file was moved." and moves nothing.
- A new save, a Cancel or a removal that fails before replacing the list returns an error
  (503, "The job list could not be saved, so the save was not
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
- The relay sets its mirror slot at `onstarting`, so `GET /v1/jobs` lists every provider's jobs
  while startup runs. Interrupted saves resume and accept wakeups only after the initial scans
  release the import folder. The scans cannot consume a resumed job's ordinary import timeout.
- A save already importing can finish while the provider drains. Once another provider opens its
  list or the old provider stops, late import receipts cannot overwrite the next host's list.
- `GET /v1/jobs` and `jobs.list` answer `complete: false` before the host opens or when any
  provider list could not be read. They still return the available jobs. A missing file with no
  quarantine is a valid empty list. Manual Soulseek retries queue until the initial scans finish.
- A write rejected before replacement changes nothing. After replacement, a failed directory sync
  reports 503 `JOB_DURABILITY_UNCERTAIN` with the job ID and keeps the visible change. A save
  cannot place files without a confirmed import marker.
- Repeating the same active request on the same account and provider joins it. `wait: true`
  waits for the real result or reports `JOB_PENDING` if there is no runner. An explicit `jobId`
  never creates a new save: an absent ID returns 404, a different request returns 409 and a
  finished save returns its existing job (409 `JOB_FINISHED` when waiting). Without an ID,
  repeating a finished save starts a new one.

## Deliberate differences

| Area | App | Port | Why |
| --- | --- | --- | --- |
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
- A Cancel during a delayed list write blocks placement only when the change holds. A Cancel
  after replay selection prevents replacement on all three providers and survives a restart.
- `write_stall` holds a startup scan past Soulseek's import budget and delivers a pending receipt
  after host shutdown. The next list survives. A normal drain records completion unless another
  host has successfully taken over that list.
- `relay::tests::the_job_list_is_complete_while_the_plugin_host_starts`: loopback save, Cancel
  and removal report the uncertain job ID; the partial list and recovered list agree with the
  `jobs.list` peer command after reopening.
- `write_stall` covers closing before the providers stop, same-ID retries after restart,
  account changes, waiters joining a real import, and repeated Soulseek Retry during startup.
- `fixtures/http-reference.json`: `GET /v1/jobs` answers with `complete`.
