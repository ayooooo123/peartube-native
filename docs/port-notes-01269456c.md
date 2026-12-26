# Catch-up to app `01269456c`: port notes

`JS_REF` moved from `6c50ed138` to `01269456c` (app #827 to #912). The cast changes are in
[`port-notes-cast.md`](port-notes-cast.md) and the LAN demand in [`port-notes-lan.md`](port-notes-lan.md); this
note holds the rest. `PARITY.md` names the app PRs each Rust module absorbs.

## Deliberate differences

| JS | Rust | Why |
| --- | --- | --- |
| App #1061 opens inactive Hypercore sessions to replay this device's channel logs. | Rust reads the saved heads, `referrer` and local blocks directly from the store, and decodes Autobee values. | The same evidence is available without joining peers, reopening former channels or requiring a vault key. An incomplete scan cannot authorize deletion. |
| `rangesKnown(core, found)` checks that every peer has sent its sync, that no peer is longer than the local core, and that every peer discovery found has opened the core's channel. | `rangesKnown = peers >= found && (peers == 0 \|\| whole > 0)` | `hypercore-rs` keeps each peer's `remoteSynced` and remote key private. The stand-in never reports `true` with fewer peers than discovery found. |
| A lookup round that fails leaves `isDiscoverySettled` false. | A round settles when peeroxide's `refresh` returns `Ok`, the swarm is not suspended, and the round is the latest. | peeroxide's `SwarmHandle::refresh` returns `Ok` after a failed lookup, so a failure cannot be seen. |
| The stall guard checks every entry of `core.peers` and counts `rawBytesRead + bytesReceived` as received. | A core peer with no live connection on this node is left out, and `received` counts transport reads (`WireBytes` rx). | The peer stats come from `hypercore-rs` `Core::peer_stats` joined by remote key with `Network::stall_peers`. `hypercore-rs` counts data as processing from the channel reader until it is stored, which includes data queued for the core's actor. |
| Sealed pending account lines are skipped while the account is idle or its `pendingRevision` moved. | Sealed pending lines drain only on unlock. | The Rust vault drains in one place, so the idle and revision skip has nothing to guard. |
| A legacy store that cannot be read is skipped. | It is quarantined, as before this range. | Kept from earlier Rust changes; stricter than the app. |
| A revoked device and a pre-append `dry_run` rejection end a write in the app's own way. | Both answer `Err`. | Kept from earlier Rust changes. |
| A reclaim imports follows from `discover.json` and `discover.enc`. | It imports `discover.json` only. | The port keeps one plaintext `discover.json` and has no `discover.enc`. |
| File-system errors carry Node's texts. | They carry the Rust `std::io::Error` texts. | Different runtimes. |
| The mirror waits for a late library write on its promise. | It polls every 100 ms. | The late write is recorded in `MirrorFiles::landed_file`, which has no waiter. |
| A Soulseek `placing` entry whose `from` is not text skips that one move; an `identity` that is not text is ignored, and a first entry whose `root` is not text places in the current import folder. | It drops the whole entry. | The plan is parsed into typed moves. Neither engine writes such an entry. |
| A durable Soulseek download that retries only logs in again (`ensureLoggedIn`, `src/providers/soulseek.js:1137`); it never resets the client. | From its second attempt on, a retry resets the client (`reset_client_if_idle`), and closes it only while it is still the client the download failed on. | A replacement client that a settings change opened stays open, so a search or browse on it does not end with `session-closed`. |
| A Soulseek job list save takes its snapshot and writes the file in one synchronous turn (`saveJobs`, `src/providers/soulseek.js:735-771`). | A save lock covers each save from its snapshot to its write. | The Rust snapshot and the write run on different threads; without the lock an older snapshot could replace a newer placement plan on disk. |
| A Soulseek job's saved `request` holds `username`, `callerId`, `callerRelease`, `rawTitle` and `callerTrack` (`src/providers/soulseek.js:1618`). | It also saves the caller's `artist` and `album` hints after them, only when the caller gave one. | The port uses them when a peer's tags and folders name no artist or album. The app ignores the two keys and keeps them when it saves the job again. |
| A Soulseek job list entry is skipped only when it has no `id`, no `request.username`, or no items with text `base` and `filename`; any other field takes a default. | The same entries load, and the port also loads the snake_case job list that its earlier versions wrote (`completed_files`, `file_index`, `part_dir`, `transient_failure`, `auto_resumes`, and `caller_id`, `release`, `title`, `track` in the request). | An install that ran an earlier port keeps its jobs; the port writes the app's names from then on. |
| A Soulseek placement checks for a cancel and places in the same tick (`src/mirror.js:759`), so a cancel cannot land between them. | The placement checks for a cancel and marks the import started under one job lock, before it writes anything; a later cancel finds the import started and leaves the job alone. | The Rust check and the writes run on different threads; without the lock a late cancel dropped the job from the saved list while its files still landed, with no plan for a restart to finish. |
| `unchanged` falls back to the base name for a root file. | No base-name fallback. | Older than this range. |
| `listProviderJobs(names)` takes an optional filter. | `list_provider_jobs()` keeps its signature; the filtered form is `list_provider_jobs_of(names)`. | The relay's callers stay unchanged. |
| Diagnostics report the Bare runtime and version, and format log arguments with `formatArgs`. | They report the Rust engine's runtime and version, and log the text of each event. | No JS runtime. |
| Diagnostics clip a long field by UTF-16 units. | They clip at whole characters. | A Rust `String` is UTF-8; a cut never splits a character. |
| Node events are logged from the factory. | Node events are logged after the factory succeeds, from `App::start`. | The factory belongs to the node crate, which does not know the diagnostics sink. |
| The worker reads the host's grace. | The grace is fixed at 15 s, and the close budget is 14 s. | Every host passes the same 15 s. |
| A call still running when the worker closes ends with the node, or never answers once the worklet ends. | The backend answers `Node closed` to a call still running 2 s after the app's close. | A host's shutdown answers every call beside the loop, and a call that waits on no node (a `pairJoin` looking for its inviter) would hold it. |
| A worker `remove` with no peer API still runs `removeEntries`. | With no API, `App::remove_entry` runs the same `removeEntries` without a mirror. | The mirror lives in the API; without it there is no staged copy to delete. |
| `suspend()` closes idle connections only (`closeIdleConnections`, `src/peer-api.js:409-412`); a request in flight runs on and is answered. A handler never stops once called. | The suspend cuts every connection, busy ones too. A write runs to its end once its body is read (`http::Start`), but its answer is lost; a read, a write still sending its body, and the writes in `http::starts_itself` are dropped. | Kept from the app #827 port: no socket stays open across the suspend. A dropped handler had changed nothing, or finishes its node change in `finish_node_change`; the client retries as after any cut connection. |

## Soulseek import folder rule

Both engines follow this table (`finishPlacing` / `finish_placing`, app PR #919). "Waits" means that the plan, the
download folder and the temp folder record stay, and the job error is "the import folder <root> is not available".
"Another import folder" covers both the current watch folder and the folder that an older plan names. Only
`<storage>/staging` is never a mount.

| Path | Kind | Missing | Unreadable | Empty | Read-only, with entries | Entries, no album folder | Album folder present |
|---|---|---|---|---|---|---|---|
| First placement of a download (`place`), and a retry, which downloads again: only a failed job without a plan can retry | Current import folder, of any kind | Made (`mkdir -p` of the album folder) | Places if it can write there, else the job fails without a plan | Places | The album folder fails, so the job fails without a plan | Places | Places in it; a taken name gets a free one |
| Restart recovery, and dismissal finishing a plan (`finishPlacing`) | Another import folder | Waits | Waits | Waits | The temp folder fails, so it waits with that error | Places, and makes the album folder | Places |
| The same | `<storage>/staging` | Made, then places | Places if it can write there, else waits with the error | Places | The temp folder fails, so it waits | Places | Places |
| Stale temp folder removal (`removeStalePartDir`), before both of the above | Another import folder | Makes nothing; the record stays | The record stays | The record stays | The record stays while the folder cannot go | It goes if ours; a missing one counts as gone | It goes if ours; a missing one counts as gone |
| The same | `<storage>/staging` | A missing one counts as gone | The record stays | A missing one counts as gone | The record stays while the folder cannot go | It goes if ours; a missing one counts as gone | It goes if ours; a missing one counts as gone |

A plan whose temp folder record stays does not place: it waits with "the temp folder <dir> of an earlier placement
could not be removed", so a new temp folder never takes the record of an old part copy. "A missing one counts as gone"
uses the same test as placing (`importFolderUp` / `import_folder_up`).

The first placement's choice of the current folder is the mirror's, at start (`writableDir` in `src/mirror.js`,
`writable_dir` in `mirror.rs`). It is not in this rule: a download that lands after the watch folder has gone or
emptied still goes to the folder that was chosen at start.

## Calls beside the worker loop: order

`worker.js` runs only `init`, `start` and `receiverStart` in `serial`. Every other call does `await current()`,
which waits for `serial.idle()`, and then runs outside `serial`. JS runs the part of a call before its first pending
`await` before it reads the next line, so that part lands before any later call and any later `serial` step
(`createQueue` in `worklet/helpers.js` chains the steps on promises). The parts after a pending `await` run side by
side, and only a lock of the module orders them. The port runs `vaultSetup` and `vaultUnlock` in the loop as well;
that is a native choice for the vault-keys row in `PARITY.md` (the port locks the vault at a suspend), not a `serial`
rule of `worker.js`. The backends go on to the next line once a call beside the loop has run up to its first wait
(`backend::answer_or_start`), and a tokio lock it waits for is granted in request order. A call that ends without
waiting is answered before the next line, so two such calls sent in one write answer in request order, as the app
answers the `status` and `search` of `tests/ipc.rs` (`worker_matches_worker_js_line_for_line`). Before this, a call beside
the loop ran on another thread with no order against the next line.

"First part" below is the part before the first wait. "Both side by side" marks a pair neither engine orders.

| Calls | State they write | Who reads it | JS order | Rust order |
| --- | --- | --- | --- | --- |
| `vaultLock`, then `start`, `receiverStart` or `vaultUnlock` | The identity's vault keys | `start` copies the unlocked key (`node.vaultStatus().locked`, `reopenVaultKey()`, `worker.js:377`); `vaultUnlock` | `lockVault()` is synchronous after `current()` (`node-methods.js:101`) | The identity lock is the call's first wait and is granted in request order, so the keys are gone before `start` reads them (`a_started_call_runs_up_to_its_first_wait_before_the_loop_goes_on`) |
| `ensureVault`, `vaultAddSlot`, `vaultRemoveSlot`, then any vault call or `start` | The vault file and slots | The next vault call, `start` | Synchronous after `current()` (`node-methods.js:80-122`) | The same identity lock, in request order |
| `vaultSetup`, `vaultUnlock`, then anything | The vault keys, sealed pending lines | Everything | Synchronous after `current()` | Run to their end in the loop (`lifecycle::VAULT_KEYS`) |
| `vaultLock`'s account close against an account write | The account session | Account reads and writes | The account's `serial` (`src/node/account.js:58`) | `Account::lifecycle`, a tokio lock granted in order |
| `normalizeSettings` | Nothing (it answers the normalized settings) | | | |
| `setCacheMax`, then `clearCache`, `pin` or `storageBreakdown` | The blob cache ceiling (in memory) | The blob store's eviction | `setCacheMaxBytes` is synchronous | Synchronous in the first part |
| `registerExternalLegacyDirs`, then `reclaimLegacyStorage` or `migrateLocalLibrary` | The remembered legacy folders | Reclaim and migration | Synchronous | Remembered in the loop, recovered beside it |
| `addSource`, `openUri` of a channel, then `removeSource`, `focusSource`, `search` | The followed list | Every source call | `ensureSourceRecord` is synchronous; the open is not | The record is added in the first part |
| `removeSource` against an open of the same channel in flight | The followed list, the channel's bee, topic and landing | The open | `removeSource` awaits `src.opening` (`src/node/sources.js:372-389`) | `remove` waits for the record's `opening` lock (this round; it did not wait, so the open joined the unfollowed channel's topic again: `an_unfollow_waits_for_the_open_in_flight`) |
| `addSource` and `removeSource` of the same channel | The channel's record, topic, wakeup and landing | Each other | App `25fc5ca27` runs them in request order per channel (`inKeyOrder`, `src/node/sources.js`). Before it, a follow made a new record during the unfollow's `hibernateSource` and `leaveOverlayTopic`, and the cleanup left the topic the follow joined. With only a wait for the cleanup, an unfollow sent after that follow found no record, answered `removed: false`, and the follow then followed the channel again | `Sources::order` (`KeyOrder`): each call takes its turn on the key at its first poll and holds it to its end, topic leave included (`a_refollow_waits_for_the_unfollow_in_flight`, `an_unfollow_sent_after_a_waiting_refollow_runs_after_it`) |
| Two opens (`addSource`, `focusSource`, `search`, startup wakes) | The awake channels under the cap | The cap check | `withPoolLock`: one open at a time | `Sources::pool` (this round; both opens found room and the pool went over the cap: `channels_open_one_at_a_time_under_the_cap`) |
| An open against the same channel going to sleep (a pool victim) | The channel's bee | The caller of the open | `wakeSource` awaits `src.closing` | The record's `closing` lock (this round; the open handed out the bee the sleep then closed: `a_wake_waits_for_the_sleep_in_flight`) |
| `grantWriter`, `revokeWriter`, `renameWriter`, the grant of `pairApprove` | The writer roles | Each other | `inWriterOrder` (`createWriterChanges`, `src/node/devices.js`). Before app `6de3668a1`, `grantWriter` and the pairing grant ran outside it, so a rename could read the owner role before a downgrade landed and grant it back after | `WriterOrder`: the HTTP grant and `PairHost::grant_writer` take a turn too (`a_rename_sent_after_a_grant_keeps_the_role_it_granted`). A change dropped before its turn came hands its wait on, so the next one still waits for every change before it (`a_change_dropped_before_its_turn_keeps_the_next_one_waiting`) |
| `rotateEpoch`, `claimDevice` against writer calls | Roles, epoch, owner record | | Both side by side | Both side by side |
| `pairStart`, `pairCancel`, `pairDeny`, then pairing calls | The pairing session | `pairStatus`, `pairApprove`, `pairJoin` | Synchronous after `current()` (`src/node/pairing.js:252,358,394`) | Synchronous in the first part |
| `pairJoin`, `pairAccept`, `pairApprove` against `pairCancel` | The pairing session | | A cancel ends the inviter session; a `join` in flight runs on | The same |
| Two `pairJoin`s, or two `pairAccept`s, side by side | The verification code (`joining`), the pair topic's LAN hold | | App `b71083091` gives each attempt its own LAN hold id (`pair:join:<n>`, `pair-cand:dial:<n>`) and a code of its own; from `f24351394` the device shows the newest live attempt's code. Before it, both held one id, so the first to end released the other's LAN topic, and a failed join cleared the code of the one still waiting | The same (`a_failed_dial_keeps_the_lan_topic_of_the_dial_beside_it`, `a_failed_join_keeps_the_code_of_the_join_beside_it`). The join's pair topic is a counted session topic, refreshed while it looks for its inviter, as the app's `swarm.join` session is |
| `castRemove`, then cast calls | The saved receivers | `castStatus`, `castPlay` | `removeReceiver` is synchronous after `ensureCast()` | The controller is taken in the loop and the removal is synchronous in the first part |
| `castPair` against `castRemove` | The saved receivers | | Both side by side after the pairing's network wait | The same |
| `migrateLocalLibrary`, `reclaimLegacyStorage` | The running channel, the legacy folders | Each other | A second call joins the running migration (`inflight`, `src/node/migrate.js:425`); the reclaim's folder removal runs side by side | The same (`migrate.rs` in-flight run) |
| `clearCache`, `pin` | Blob cores, pins | Each other, `storageBreakdown` | Both side by side after their first wait | The same |
| `accountPut`, `accountDelete` | The account | Each other, `start` | The account's `serial` | `Account::lifecycle` |
| Any call against a later `suspend`, `resume` or `close` | | | The first part lands first; the rest runs on, and the close ends it with the node | The first part lands first; the rest runs on, and a host shutdown answers `Node closed` 2 s after the close |
| Any call against an earlier `init`, `start` or `receiverStart` | The node | Every call | `current()` waits for `serial.idle()` | The loop runs the step to its end before it reads the next line |

## Follows and unfollows: a wait before the key order

A call takes its place in a key's order (`KeyOrder::turn`, `inKeyOrder`) when it first runs into it. A call that
waits on something else first, then queues, can be passed by a call sent after it. Every caller that ends in
`Sources::add`/`remove` or a metadata `add_source`/`remove_source`:

| Caller | Wait before the order | Status |
| --- | --- | --- |
| Access link (`addSource` of `peartube://access/`, `openUri` of one) | The epoch key save (`addAccessKey`, `add_access_key`), which waits for the identity lock a vault call or identity read can hold across waits | Fixed in both engines: the link takes the channel's place first and saves the key inside it (`an_unfollow_sent_after_an_access_link_runs_after_it` in both) |
| `addSource`, `removeSource` from the worker (`node-methods.js:55-63`, `App::add_source`/`remove_source`) | None: `current()`/`node?` then the call | In order. The loop polls the call up to its first wait (`backend::answer_or_start`), and the turn is that wait |
| `openUri` of a channel link (`catalog.js:442`, `Catalog::open_uri`) | None: the parse is synchronous | In order |
| `openUri` of a metadata link (`catalog.js:438`, `CoreNode::open_uri`) | None | In order (`MetaStore::add_source` parses, then takes its turn) |
| HTTP `POST /v1/sources`, `DELETE /v1/sources/:key` (`http.js:885,893`, `http.rs`) | The POST reads its body first | Ordered by when each request's body arrived; two connections have no other order. The same in both engines |
| Account source sync (`http.js:284,297`, `relay.rs` account sync) | The account read and the local list | Not this gap: it reconciles from a snapshot. A follow it adds or a removal it makes runs in the key's order like any other. The same in both engines |
| Ghost source cleanup after a migration (`migrate.js:385`, `migrate.rs`) | The account read and the followed list | Not this gap: it removes the migrated channels, the end state it wants, in the key's order. The same in both engines |
| Startup sources (`sources.js:434`, `Sources::new`) | None: before any call | In order |
| Metadata sources from settings (`peer-api.js:183-185`, `relay-helpers.js:279,378-380`, `adapters.rs`, `relay.rs`) | The settings read | Not this gap: each add or removal takes its turn first. The same in both engines |
| Metadata HTTP (`meta-http.js:287,319`, `meta_http.rs`) | The body read | As the source routes |
| Device pairing, QR follow | None: pairing follows no channel; a QR code opens a link through `openUri` | As `openUri` |

## HTTP handlers across a suspend or a dropped client

The app and the relay serve the same JS handler (`src/http.js`; `bin/relay.js` and `src/peer-api.js` only wrap it),
and JS cannot abort a call it started: a suspend or a client that goes away leaves the handler running to its end.
The port dropped the handler's future at a suspend (the API server aborts its connections) and when a client went
away, so a node call stopped at whatever wait it had reached. An unfollow had removed the record and not yet closed
the bee or purged the landing, and the retry answered `removed: false` with the cleanup lost. A `pairJoin` dropped
between the join and the relay's recovery lost the joined seed, which the relay keeps only in memory.

Both servers now run each request on a task of its own (`http::answer`) with a start point (`http::Start`).
`Api::handle` reads the whole body of every write (`POST`, `PUT`, `PATCH`, `DELETE`) before its route runs and then
marks the start, so a new write route runs to its end without a mark of its own. A client that goes away, or a
suspend that cuts its connection, before the start ends the handler: a request still sending its body holds nothing
up and changes nothing. From the start the handler runs to its end; only the server's close (`ApiServer::close`)
ends it. Reads mark no start and are dropped, as before: they have nothing to finish.

The writes in `http::starts_itself` do not start once their body is read. Each has a reason:

| Write | Start | After a suspend or a dropped client | Reason |
| --- | --- | --- | --- |
| `PUT /v1/settings`, `POST /v1/restart` | None | The node close and reopen finish in `finish_node_change`; the request is dropped | The wait for the settings lock before the change, and the answer after it, change nothing. A relay reopen is not held up by a request whose client left (`settings_apply_after_client_disconnect`, `restart_finishes_after_client_disconnect`) |
| `POST /v1/identity/recover` | None | The claim is dropped; the relay's reopen after it finishes in `finish_node_change` | The claim can wait for the owner record without limit, and dropping it releases the identity lock (`relay.rs`, `recover_mnemonic`; `identity_reopens_after_client_disconnect`, `identity_saves_the_channel_after_client_disconnect`). JS keeps waiting |
| Writer grant (`POST /v1/identity/writers`), revoke (`DELETE`), rename (`PATCH`/`PUT /v1/identity/writers/<key>`) | `req.start.begin()` once the writer turn is ready | Runs to its end (`a_revoke_cut_off_by_a_suspend_still_finishes`); before its turn, the request leaves the queue | A queued change has done nothing yet, and a client that left need not hold the writer order up. JS keeps it queued |

Every other write starts once its body is read: the source, channel, entry, cache, identity, vault, account,
pairing (`pairJoin` and `pairAccept` too), discover, external, plugin, job, mirror, cast and metadata routes.
`a_write_cut_off_by_a_suspend_still_finishes` drives a table of them through a node call that holds between two
steps; `a_pair_join_cut_off_by_a_suspend_still_saves_the_seed` covers the joined seed.

## Topic join and leave after a rejoin

Every topic or subscription that one path joins and another leaves, checked for a leave that lands after the same
topic was joined again and undoes the new join. "Ordered" means the later join always reaches the swarm after the
leave. peeroxide runs swarm commands in the order they were sent and does not count joins; a Hyperswarm
`PeerDiscovery` counts its sessions, so in the app a stale `destroy()` ends only its own session.

| Pair | App | Port before this round | Port now |
| --- | --- | --- | --- |
| Follow and unfollow (`channel:<key>`) | Race: a refollow during the unfollow's cleanup is undone (`src/node/sources.js:372-387`, `joinOverlayTopic` returns early while the old id is held) | Race: the same, and `leave_topic` spawned the leave, so its bookkeeping ran later still | Ordered: follows and unfollows of a channel run in request order (`KeyOrder`); `remove` awaits the leave (`a_refollow_waits_for_the_unfollow_in_flight`) |
| Wake and sleep of one channel | Ordered: `leaveOverlayTopic` deletes the id synchronously, and `wakeSource` awaits `src.closing` | Race: the spawned leave could remove the id after a wake that waited for the sleep had joined (a join of a held id does nothing) | Ordered: `hibernate_with` awaits the leave under the record's `closing` lock; `wake` joins before it publishes the bee, so a sleep that takes the bee leaves after the join |
| Metadata channel add and remove (`meta:<key>`) | Topic ordered: the leave's bookkeeping runs before the first `await`. The cleanup's `destroyWakeup(scopeId)` runs after `bee.close()`, so a re-add during it loses its wakeup | Topic ordered: `close_source_record` awaits `leave_overlay_topic` before its first other wait. `unregister_topic` and `unregister_scope` run after waits, so a re-add during the cleanup loses its replication scope | Ordered: adds and removals of a channel run in request order (`MetaStore::order`, `KeyOrder`), each to its end (`a_resubscribe_waits_for_the_removal_in_flight`, which sends remove, add, remove). The app takes the same fix in `src/node/meta.js` (`inKeyOrder`, branch `fix/media-suspend-cast-holders`) |
| Watch link swarm eviction (`source-swarm:<key>`) | Ordered: the evicted id is deleted synchronously | Race: `join_ephemeral_source` spawns the evicted id's leave; a rejoin of that key before the task first runs joins nothing, and the leave then removes the topic and the list entry | Ordered: `leave_overlay_topic` is synchronous, so the eviction's leave ends before `join_ephemeral_source` returns. Overlay joins and leaves reach the swarm through the topic worker, sent under the `overlay_topics` lock (`a_watch_link_reopened_after_its_eviction_keeps_its_swarm`) |
| Pairing session topics | Ordered: each `swarm.join` is its own session | Race: `TopicJoin::leave` sends its leave from a task; a session joining the same topic within that time loses it. Each invite has a fresh topic, so only a dialer retrying the same invite at once can hit it | Ordered: the network counts the sessions on each public session topic as Hyperswarm does and leaves the topic with the last one, through the topic worker (`a_session_leave_keeps_the_topic_another_session_holds`) |
| Video and content bucket topics, blob swarm | Hyperswarm sessions | Ordered: every join and leave goes through the ordered topic worker (`TopicCommand`) under the content lock | Unchanged |
| LAN topics (`lan_topics`, mDNS and isolated LAN DHT) | Counted by id | Ordered: synchronous joins and leaves, counted by id | Unchanged |
| Private overlay sources (`joinSource`, `leaveSource`) | Ordered: the id is deleted synchronously | Ordered when the leave is awaited: `leave_source` removes the id before its first wait. The spawned leaves above are the exceptions | Ordered: `leave_source` is synchronous and runs under the `overlay_topics` lock |
| Account topic | Ordered: the leave is awaited before the next account joins | Ordered: `swarm.leave` is sent before the next join, even when its 2 s wait ends first | Unchanged |

## Soulseek temp files under an import folder

Every temp folder or partial file that a Soulseek placement makes under an import folder, and the durable record that
lets a restart find and remove it. Both engines (app PR #919). A record is "durable" when the job list that holds it
was saved before any byte lands.

| What | Made by | Record | Saved before data lands |
|---|---|---|---|
| Temp folder `.slsk-part-XXXXXX` of a first placement | `place` → `recordPartDir` / `record_part_dir` with the plan | `partDir` on the job, its `owner` token in the folder | Yes: the plan and the record are one save, made before the folder (since the placement matrix round; before, a stop between the folder and the save left a folder with no record); a failed save makes no folder and moves nothing, and a folder that cannot be made takes its record away again |
| Temp folder of a restart recovery | `loadPersistedJobs` → `finishPlacing` → `recordPartDir` | The same | Yes, since app PR #919 r10 (before, its record was never saved). A plan without `root` (made before plans named their import folder) gets the folder it places into in the same save, so a later start that falls back to another folder still finds the temp folder (r11) |
| Temp folder of a dismissal that finishes a plan | `cancelJob` / `cancel_job` → `finishPlacing` → `recordPartDir` | The same | Yes, since app PR #919 r10 |
| `part` file, the copy of a move across file systems | `moveFile` / `move_file` inside the recorded temp folder, renamed to its name once whole | The temp folder's record | Yes: it is only written inside a recorded folder |
| `into` note of a move across file systems (`{from, to, size, sha256}`) | `moveIntoPlace` / `move_into_place`, written in the temp folder after the copy is on the disk and before its rename, removed only after the list of mirrored files holds the copy (`listPlaced` / `list_placed`) | The temp folder's record | Yes, since app `51fb2cae9` (PR #919 r12): a stop after the rename and before the source goes left both files, and the next placement copied the source again to a numbered name. Now a restart or dismissal that finds the note, no `part` file and a file of the noted size at `to` removes the source and points the plan entry at `to` (`landStoppedMove` / `land_stopped_move`). Since app `6a9b84b81` (PR #919 r13) the note and the temp folder record also stay while a landed copy's source is still there (the source removal failed: `EACCES`, `EBUSY`), where the placement's cleanup removed both and the next placement copied again; the landing waits until the source goes, then writes the sidecar and the list of mirrored files itself, and a temp folder that holds a note takes no other move of the plan. Since app `9f6cc4fad` (PR #919, peartube-native #135 r16) the note also stays after the source goes until the copy is listed: a stop between the source removal and the list write left a copy that neither the plan's identity nor a note named, so removal kept it; the first placement, a recovery and a landing now list the copy before the note goes, and a recovery stops at a failed listing instead of letting a later file clear the note. Since app `37db242d3` (PR #919 r14, peartube-native #135 r17) a clip's `.json` sidecar is also on the disk before the note goes: the first placement listed the copy, let the note go and only then wrote the sidecar, so a stop between the two left a clip that the recovery skipped (its download gone, a new inode) and the import named by its file name. Every placement now writes the sidecar first, whole and durable (`writeSidecar` / `write_sidecar`: a temp file, its sync, a rename; the text then a newline), then the list, then lets the note go. A recovery that moves a download to a numbered name (another file has the planned name) saves that name in the plan before the move, and moves nothing when the save fails: a stop after the rename left a plan that named the other file, so the next start skipped the track and never listed it. Since app `4764b3918` (PR #919, peartube-native #135 r18) a recovery counts only a path that is not found (`ENOENT` / `NotFound`) as missing (`found`): an album folder that denied access at a restart made the landed copy look missing, so the note and the temp folder went, the identity check skipped the file, and the start after access returned lost the clip's id and title. Any other lookup failure now keeps the note and the plan, is logged, and the next start tries again; the landed note, the source, the identity at the planned name, the sidecar, the move's target and note, and a new temp folder's name follow that rule |
| `identity` of a plan entry that has none (a plan from an earlier version) | `finishPlacing` / `finish_job_placing`, from the download in the download folder | Saved with the temp folder's record | Yes, since app PR #919 r13: a stop after a rename and before the next save left no proof of which file at `to` was the download, so it never reached the list of mirrored files |
| Album folder, album pin, mirrored list, `.json` sidecar | First placement, before and with the moves | Not temp: album data, removed with the album by the mirrored list | Not applicable |
| Download folder `.slsk-job-<id>` and its `.part` files | The download | The job itself | Under `<storage>`, not an import folder |

Outside Soulseek, `placeFiles` in `src/providers/save-jobs.js` (the other save providers) copies straight to the final
name when a rename crosses file systems, with no temp folder and no record: a stop in the middle of that copy leaves a
partial file in the import folder. Not changed here.

The placement matrix test (`a placement that stops at any step keeps the placement rules in every state of the drive`
in `test/soulseek-placing-retention.test.js`, `a_placement_that_stops_at_any_step_keeps_the_placement_rules_in_every_state_of_the_drive`
in `src/providers/soulseek.rs`) stops a restart's recovery and a dismissal at each step (before and after the record
save, before the copy, in the middle of the copy, after the move, after the list, after the note removal, before and
after the last save), and a move across
file systems after the fsync, in the middle of its copy, after the copy, after the rename onto the album folder, after
the source removal (before the record clear), after the move, after the list, after the note removal, before and after
the last save, and with a source removal that fails once (`EACCES`) or until the drive is back
(`EBUSY`). Each row places an album track and a clip; a clip also stops after its sidecar, and keeps the id and title
of its sidecar. Two tests stop with every file's inode kept (hard links): `a clip whose first placement stops at any
step keeps its id and title after a restart` stops a clip's first placement, and `a recovery that moves a file to a
numbered name and stops at any step lists it after a restart` stops a recovery whose planned name holds another
program's file, both with a rename and with a move across file systems. JS makes `rmSync` of the source fail. Rust makes the download folder read-only (Unix, not as root), so
the job's cleanup of that folder fails too, as it does for a real source that cannot be removed. Rust before r13
ignored a failed removal, finished the job and dropped the note; with only the removal failing, the job's cleanup
then removed the source and hid that. The next start meets
the drive up, offline with the fallback folder, as an empty mount, unreadable (Unix, not as root), or the plan without
`root`; later the drive is back. Every cell checks the same rules: a temp folder has its record, nothing lands outside
the plan's folder, the job, plan and download stay until the track is placed, and the track ends placed once, on the
list of mirrored files, with no part copy left (Rust also checks that the download folder is gone). The snapshot that
the test restores copies every file, so a rename's
identity cannot hold across it: for a stop right after a rename, or after a rename and its sidecar, the list rule
is in its own tests (`a restart that stops after a rename lists the file that it moved`, and the two tests above that
keep every inode). A plan without `root` whose stop came before that folder was saved places into the folder of the next
start, the fallback folder when the drive is offline: it names no other folder.

## Not ported

- `repairUnannounced()` (`src/acquire.js`); see [`port-notes-external-meta.md`](port-notes-external-meta.md).
- Vectors of the app tests that S4's ports (`acquire-announce-retry`, `library-write-stall`,
  `soulseek-placing-retention`, `clear-cache-work-dirs`) leave out: the trigger of a write after its landing,
  `CHANNEL_NOT_WRITABLE` through Cancel, the Clear Cache vector with a live acquire job, and the four
  file-system fault vectors of `library-write-stall`. `remove-staged-copy` is ported as
  `tests/remove_staged_copy.rs`.
- Every worker call but `init`, `start`, `receiverStart`, `vaultSetup` and `vaultUnlock` runs beside the loop in the
  line and HRPC backends. `worker.js` runs the vault two outside `serial`; the port keeps them in the loop because it
  locks the vault at a suspend and refuses them after it. The in-process `AppHost` (the Mac app) still runs each
  call inside its loop, so a call made there waits behind one that waits for a grant or an inviter. See README “Known gaps”.
- `src/node/core-watch.js` for every Corestore core: the port logs core anomalies for blob cores only.
- App #907 and #911: the blob garbage pass of a worklet that never suspends (the Android TV receiver). That
  engine is `js`, and the Rust store is TinyRocks.

## Not compared with the app

- App #902, the claim at open and after unlock: proving that the claim lands needs a live owner over a testnet;
  the offline test cannot see it, because Autobee holds an unadmitted optimistic write.
- The `MEDIA_SUSPENDED` read path: the media session's unit tests cover it; no test drives it over a real HRPC
  pair.
- App #895 `remote-tokens` and the S1 `join_holder` against a JS relay: no interop case yet (the LAN harness needs
  multicast; `tests/js/search-mixed.mjs` has a JS relay but no TV side).

## Evidence

- 2026-12-25: app #1061 (`26fab68e0`): an empty primary, a backup, or a missing file in a store we
  reopened cannot prove that there are no saves. A log truncated to zero can look unused. If the scan
  names no copies, a log has a hole, or a guest has no channel history, the ceiling evicts nothing
  and Clear Cache reports that it deleted nothing. A complete recovery protects the listed copies
  but still reclaims streamed blocks. The fresh-store fixtures still reclaim 2,457,600 bytes;
  `fixtures/gen/check.mjs` matches all 16 references.

- 2026-12-16: `PEARTUBE_APP=<app at 01269456c> node fixtures/gen/check.mjs`: before the bump, 12 match and 3 differ
  (`http` and `js`: watch results list `peers`, app #899; `identity`: `finalFile` lists `formerFounded`, app #894);
  after it, 15 of 15 match.
- 2026-12-16: `JS_REF` is app `1dd01d927` (#914), which changes no contract file (`src`, `bin`, `worklet/worker.js`);
  `check.mjs` at that commit: 15 of 15 match.
- 2026-12-16: `JS_REF` is app `836f18c79` (app PR #917 on app main `cb4364688`). Its contract changes are
  `src/traffic.js` (app #916, ported in native #134) and `src/peer-commands.js` `settings.update`, whose reply
  `peer_commands` already matched. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-16: `JS_REF` is app `7748c8c4c` (app PR #918, on top of app #917 `88261c6f9`). Its contract changes are
  `src/providers/soulseek.js` (a closed client ends its pending calls with `reason: 'session-closed'`, ported as
  `providers::soulseek`) and `src/node/migrate.js` (a marker is trusted only with `unmigrated: 0`, ported as
  `node/migrate`); the `settings.update` reply of app #917 is unchanged since `836f18c79`. `check.mjs` at that
  commit: 15 of 15 match.
- 2026-12-16: `JS_REF` is app `79c209f38` (app PR #919, on top of app main `1b51f9a98` with #917 and #918). Its
  contract changes are `src/media-session.js` (a suspend ends a read the player holds back, ported as
  `media_session`) and `src/cast.js` (a load whose blob core does not open leaves its holders, ported as
  `cast/receiver`). The Soulseek durable-retry reset is a Rust-only fix with no app counterpart (see Deliberate
  differences). `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `879c771ea` (app PR #919 head). Its contract changes are `src/media-session.js`
  (`916c5f679`: the read loop races its stop once, not each write; the port keeps the per-write race, with the same
  result) and `src/providers/soulseek.js` (`879c771ea`: each moved file goes on the list of mirrored files as it
  lands, ported as `providers::soulseek`). `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `0b35f5708` (app PR #919 head). Its contract change is the optional `identity` of a
  Soulseek `placing` entry (`src/providers/soulseek.js` `fileIdentity`). The port writes the same bytes: `dev:ino` in
  decimal from `lstat`, left out off Unix, for anything but a plain file, and when either number is past 2^53 − 1,
  which the port now checks as well (`identity_of`). `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `0da05f82d` (app PR #919 head). Its contract change is the `root` of a Soulseek
  `placing` entry (`planRoot`, `finishPlacing`, `makePartDir(root)`, `removePartDir(record, root)`) and a restored job
  with a plan counting as saved. Both engines write a plan entry with the same keys in the same order: `from` (the
  download's file name), `to` (relative to the import folder), `root` (the resolved import folder), then `sidecar`
  (`{"id","title"}`, single non-album file only) and `identity` (see above) only when set. `check.mjs` at that commit:
  15 of 15 match.
- 2026-12-17: the Soulseek jobs file. The port wrote its own snake_case names, so the app dropped the request
  fields, `completedFiles` and `fileIndex` of a list the port wrote, and the port dropped every job of a list the
  app wrote (and left its downloads in `.slsk-job-<id>/`). The port now writes the app's file key for key.
  `fixtures/gen/soulseek.mjs` records, as `jobsFiles`, the file the app's plugin writes at app `0da05f82d` through
  a placement whose second move fails (the plan saved before the first move, the failed placement and its files)
  and through a later placement that lands. `tests/soulseek_fixtures.rs` (`jobs_file`) checks that the port writes
  the same text at each step (on Unix), restores the app's failed list and finishes its plan, and still loads a
  snake_case list. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `e951f2c2c` (app PR #919 head). Its contract change is the temp folder of a Soulseek
  placement: `removePartDir` answers whether nothing of the placement can be left, and a folder that does not go
  keeps its `partDir` record (end of a placement, restart; a dismissal that finishes the plan removes it).
  `isDirectory` replaces a `statSync` option that bare-fs lacks; the port uses `Path::is_dir`. The backend runs a
  `remove` that waits for a grant beside the worker loop, and a host shutdown ends it (worker row in `PARITY.md`).
  `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `37f8ec775` (app PR #919 head). Its contract changes are three Soulseek rules, ported
  in the same round: a restart or a dismissal that finishes a plan removes the stale temp folder first
  (`removeStalePartDir`); a temp folder that is not found counts as gone only while the plan's album folder
  (`planAlbum`) is there; and a plan for another import folder waits while that folder is empty and the album folder
  is missing. `check.mjs` at that commit: 15 of 15 match, `jobsFiles` included.
- 2026-12-17: `revokeWriter`, `renameWriter`, `rotateEpoch` and `migrateLocalLibrary` also run beside the worker
  loop. A relay stop gives the lifecycle step in flight 2 s, then begins the node's close under it, as
  `shutdown()` in `bin/relay.js` races `lifecycle` against 2 s: a startup directory publication that waits for a
  grant no longer holds the stop. A claim's `meta/owner` read ends with the close too, as do the account reads before an account write (`appendOp` reads a snapshot the closing session ends).
- 2026-12-17: `claimDevice` runs beside the worker loop too, and its claim appends without the identity lock, as
  `finalizeClaim` in `src/index.js` takes none: a follower restoring its channel's seed while no peer serves the owner
  record no longer holds a suspend. `revokeWriter` and `renameWriter` apply in request order, from the worker and the
  HTTP API: a rename reads the role it grants again, so beside a revoke its grant could admit the writer back.
- 2026-12-17: `JS_REF` is app `65b78a92a` (app PR #919 head). Its contract changes are the writer order
  (`createWriterOrder` in `src/node/devices.js`, used by `src/index.js`) and the Soulseek empty-mount wait for the
  current import folder (`a09e09f32`); the port has both. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: the backends route a worker call by the app's rule: `init`, `start` and `receiverStart` run in the loop
  (`worker.js` runs them in `serial`), and every other call runs beside it. The port also runs `vaultSetup` and
  `vaultUnlock` in the loop, though `worker.js` runs them outside `serial` (see the vault-keys row in `PARITY.md`);
  the messages of commits `9508731` and `b692088` read as if `worker.js` kept them in `serial`; it does not.
  `pairJoin` looked for its inviter for up to 30 s inside the loop, `reclaimLegacyStorage` joined a migration whose
  channel appends wait for a grant, and `accountPut`, `addSource`, `openUri` and `registerExternalLegacyDirs` (which
  pushes the recovered configs to Account Sync) could append there. A cast call takes the controller in the loop first, as
  `castOnLan` moves the LAN there. A host shutdown answers `Node closed` to a call still running 2 s after the close.
  A call beside the loop asks for `update` on the app's conditions, and the loop runs it ahead of the reply (it ran
  after every write beside the loop, failed ones too).
- 2026-12-17: `JS_REF` is app `0c5418ba2` (app PR #919 head). Its contract change is the Soulseek import folder rule
  above (`src/providers/soulseek.js`); the port has it. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: calls beside the loop are ordered as `worker.js` orders them (the table above). A `vaultLock` sent
  before a `start` could run after the start had copied the unlocked key, and the start reopened the vault with it.
  An unfollow could end while the channel's open was in flight, and the open then joined the unfollowed channel's
  topic again. Two opens could put the pool over its cap, and an open could hand out a bee that a sleep then closed.
  JS orders all four (`current()` and the promise chain of `serial`, `src.opening`, `withPoolLock`, `src.closing`).
- 2026-12-17: `JS_REF` is app `2f7dda893` (app PR #919 head). Its contract change is the Soulseek temp folder record
  (the "Soulseek temp files under an import folder" table above, `src/providers/soulseek.js`); the port has it.
  `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: `JS_REF` is app `6d2985051` (app PR #919 head). Its contract changes are the refollow wait for the
  unfollow's cleanup (`src/node/sources.js`, `0fb412e44`), the metadata add wait for the removal's wakeup
  (`src/node/meta.js`, `6d2985051`) and a legacy Soulseek plan's import folder saved with its temp folder record
  (`src/providers/soulseek.js`, `1ad405a6f`); the port has all three. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-17: an unfollow sent after a refollow that waited for a slow cleanup found no record, answered
  `removed: false`, and the refollow then followed the channel again; a metadata removal sent after a waiting add did
  the same. Both engines now run the calls on a key in request order (`KeyOrder`; the app's `createKeyOrder`,
  `src/node/key-order.js`, app `25fc5ca27`). Two `pairJoin`s side by side shared one LAN hold id and one
  verification code, so the first to end released the other's LAN topic and cleared its code; each attempt now owns
  its hold and its code in both engines. The port's `pairJoin` also failed when the swarm dropped the connection
  its request went on (a duplicate connection); it now sends the request again on another connection, and without a
  target after an "Invalid pairing session" answer, as `runPairJoin` and `openPairProtoChannel` do.
- 2026-12-17: `JS_REF` is app `c76f25d32` (app PR #919 head). Its contract changes are the Soulseek record saved
  before the temp folder (`a4646fa9d`), follows, unfollows and metadata adds and removals in request order per key
  (`25fc5ca27`, `src/node/key-order.js`), and a state of its own for each `pairJoin` and `pairAccept` attempt
  (`b71083091`); the port has all three. `check.mjs` at that commit: 15 of 15 match.
- 2026-12-18: an access link saved its epoch key before it took its place in the channel's order, so an unfollow
  sent after the link could end first and the link then followed the channel again. A `grantWriter` (HTTP) or a
  pairing grant ran outside the writer order, so a rename could grant back the role a grant took away. Both engines
  fix both (app branch `fix/js-link-writer-order`); see the tables above.
- 2026-12-18: two pairing attempts side by side still broke each other. In both engines an older `pairJoin`'s late
  answer replaced the newer one's code and its end cleared it, and a TV's `result` on one `pairAccept`'s channel ended
  the accept waiting for approval. App `f24351394` keeps each live attempt's code and shows the newest one, and
  matches `result` and close to the session's channel in the dialer and the candidate host; the port does the same.
  The port's inviter kept a request whose connection closed and refused the device's retry as "Another device is
  already waiting for approval"; it now ends the request on close and lets the same device's retry replace it, in
  the app's check order (`servePairOnConn`). A `pairJoin` cut off by the HTTP suspend dropped its LAN hold, topic
  session and listener; it now runs on a task of its own once it holds them and releases them when it ends, as the
  app's promise does. Both engines run the same matrix (`test/pair-attempts.test.js`, `src/node/pair_matrix.rs`).
- 2026-12-18: a writer change waited only for the change requested just before it. When that one was dropped
  before its turn came (its client left while it was queued), the next change started while an earlier one still ran:
  a rename could read the role a running revoke was taking away and grant it back (r15 #1). A dropped turn now hands
  its own wait on to the next turn. JS chains each change on the one before (`createWriterOrder`,
  `src/node/devices.js`) and drops none, so it has no such gap. `KeyOrder` waits on a fair `tokio::sync::Mutex`,
  which takes a dropped waiter out of its queue, and the cast and acquire chains wait on the earlier call's shared
  future; neither had the gap. Rust only.
- 2026-12-18: a suspend dropped an HTTP handler in flight. An unfollow that had removed its record stopped before
  closing and purging the channel, and its retry answered `removed: false` (r14 #3; r13 #4 was the same class for
  `pairJoin`). JS never aborts a running handler. Each request now runs on a task of its own, and every write runs
  to its end once its body is read. The few writes listed in `http::starts_itself` start later or never, each for a
  stated reason, so a relay reopen is not held up by a request whose client left. See "HTTP handlers across a suspend or a dropped client". Rust only: the app had no such gap.
- 2026-12-18: two more overlaps, in both engines. A TV accept whose handshake ended after a later accept had shown
  its code replaced that session, closed its TV's channel and showed its own code; it did so also after the later
  session had ended. App `30a8c5bff` numbers each accept when it starts, and a superseded handshake tells its TV
  `replaced` and fails. A dial that joined its peer by key (a retry once the pairing connection closed, or a TV's
  key) left the peer named when it ended, so the swarm kept dialing it after pairing. The dial now holds the join
  under its own id and its end leaves the peer, unless another dial still holds it or another part of the node
  named the peer first. The matrix gains `ASucceedsLateAfterBShows`, `ASucceedsLateAfterBFinishes` and a P3 check
  on direct peer joins in every cell.
- 2026-12-18: `JS_REF` is app `62c8dffbf` (app PR #919 head; after `08e8166b8` only app tests change). Its contract
  changes are the access link in the channel's order (`7eda75493`), `grantWriter` and the pairing grant in the writer
  order (`6de3668a1`) and overlapping pairing attempts kept apart (`f24351394`); the port has all three. `check.mjs`
  at `62c8dffbf`: 15 of 15 match.
- 2026-12-18: `JS_REF` is app `30a8c5bff` (app PR #919 head). Its contract changes after `62c8dffbf` are a move
  across file systems that a stop after its rename no longer duplicates (`51fb2cae9`) and a superseded TV accept and
  an ended dial that let go (`30a8c5bff`); the port has both. `check.mjs` at `30a8c5bff`: 15 of 15 match.
- 2026-12-18: two more pairing holes, in both engines. A cancel, a vault lock (a suspend locks the vault before it
  drops peers) or the node's close ended only a session that had shown its code; an accept still in its handshake
  kept its number, so it showed its code afterwards. App `a9d57a528` ends the live accept's number on each, and the
  handshake tells its TV the reason and fails with it. And a pairing dial that named its peer first left the peer
  when it ended even when cast had joined the same TV since, which cancelled cast's LAN-first fallback; under private
  routing pairing could not see cast's join at all, since the overlay keeps its peers apart from `swarm.peers`.
  Every direct peer join now has an owner and the swarm leaves the peer with its last owner, in both routing modes.
  The matrix gains `CancelWhileConnecting`, `VaultLockWhileConnecting` and `CloseWhileConnecting`.
- 2026-12-18: `JS_REF` is app `a9d57a528` (app PR #919 head). Its contract changes after `30a8c5bff` are the move
  note kept until the source is gone (`6a9b84b81`) and pairing accepts that end on cancel, vault lock or close, with
  an owner for each direct peer join (`a9d57a528`, `src/node/peer-refs.js`); the port has both. `check.mjs` at
  `a9d57a528`: 15 of 15 match.
- 2026-12-18: a cancel sent right behind a `pairAccept` could still lose to it. The worker runs each call up to its
  first wait before the next one, but the port started `pairAccept`, `pairApprove` and `pairJoin` on a task of their
  own that had not run yet, so the cancel ran first and the accept then took a fresh generation and showed its code.
  The app runs an async function up to its first `await` at call time (`pair-candidate-dialer.js` takes `gen` before
  its first `await`, and every worker method waits for the same `current()`). The port now does the same: a
  detached pairing step runs to its first wait before it moves to its own task. The matrix gains `AcceptThen…`,
  `ApproveThen…` and `JoinThen…` cells for a cancel, a vault lock and a close sent right behind each call; the app's
  matrix has the same cells, sent through the worker's dispatch (app `326a2e9c3`, test only).
- 2026-12-19: `JS_REF` is app `f0ea5bb63` (app PR #919 head). Its contract change after `a9d57a528` is the move
  note kept until the copy is listed (`9f6cc4fad`, `src/providers/soulseek.js`); `326a2e9c3` and `f0ea5bb63` change
  tests only. `check.mjs` at `f0ea5bb63`: 15 of 15 match.
- 2026-12-19: an inviter's approve of a device that sends its own writer key (stock clients send zeros) waited on
  the writer grant with the request still pending, in both engines. A cancel, a vault lock, a close or the request's
  timer behind it denied the device while the owner grant still landed, and the app's approve said approved. The app
  now encrypts and takes the request before its first `await` (`src/node/pairing.js` `approve`, app `9cf7d39a4`), so
  the device is approved exactly when its writer is granted; the port's `approve_v1` does the same before
  `grant_writer`, and ends the session only if it is still the one it approved. Both matrices gain P5 and the
  `GrantThen…` cells with a hand-played device that sends a writer key. `JS_REF` moves to an app commit at or after
  `9cf7d39a4`.
- 2026-12-19: `JS_REF` is app `b516a03d2` (app PR #919 head). Its contract changes after `f0ea5bb63`: a clip's
  sidecar before the move note and a numbered recovery name saved before its move (`37db242d3`,
  `src/providers/soulseek.js`), an approve that takes its request before it grants the writer (`9cf7d39a4`,
  `src/node/pairing.js`), and a cast that leaves the receiver's peer on every failed or cancelled open, with one
  `cast:<n>` owner per channel (`e4266968c`, `src/cast.js`, `src/node/peer-refs.js`); `b516a03d2` changes a test only.
  The port has all three. `check.mjs` at `b516a03d2`: 15 of 15 match.
- 2026-12-19: `JS_REF` is app `1bec41660` (app PR #919 head). Its contract changes after `b516a03d2`: a recovery
  that counts only a path that is not found as missing, so an IO error keeps the note (`4764b3918`,
  `src/providers/soulseek.js`), and a stop during any wait of a cast open that keeps the TV from getting a command
  (`1bec41660`, `src/cast.js`). The port has both. `check.mjs` at `1bec41660`: 15 of 15 match.
- 2026-12-19: App `9bb058abb` (`src/cast.js`, `src/cast-relay.js`): a stop cancels a queued open before
  playback starts, and cleanup of an older open leaves the replacement relay running. See `port-notes-cast.md`.
- 2026-12-19: App `4bd1d88d5` combines the Stop and reconnect rules from `70af0c6a1` with the storage
  guard from `d80b0d5fc` (#930). Refuse unsupported formats before modifying a folder or replacing an
  identity. The shared `test/fixtures/storage-format.json` cases drive `storage-format-reference.json`.
- 2026-12-19: App `6d148e19b` adds `sha256` (lowercase hex of the complete copy) to the `into` note.
  A restart checks the destination and any remaining source before unlinking or listing. Legacy notes
  require the original source for comparison. Without proof, recovery leaves the files and note alone.
  App `9b76bfb34` retires only the refused Load's Stop target. A lost reply or a disconnect during
  playback keeps the target available to Stop while the controller reconnects.
- 2026-12-19: App `4cf3d8b4d` (#933) includes other copies in Saved here. The native port
  keeps source-aware access checks and counts shared ranges once. App `841b1891e` moves on
  one volume by link, then removes the source; a file that appears at the name keeps its bytes.
  App `0e2375857`: a retry whose source and planned name are one file (the link landed, the
  source did not go) removes the source and keeps the planned name, and a move without links
  checks right after syncing its note that the name is still its empty reserved file.
  App `37fa2ceb0`: a stopped move removes the download only while the file it hashed is still at
  the name, and removal deletes a recorded file only in a folder that resolves inside its root, so
  an album folder moved out of staging with a link left behind keeps its files. App `1ccd77bc4`:
  the folder is checked before the file, so a missing file there keeps its sidecar, and the
  stopped move compares device, inode, size and mtime, so an edit in place keeps the download.
  App `171fc70f4`: ctime joins the comparison (Unix only in the port), and another file at the
  name drops the move note, so Retry and Dismiss remove the temp folder and the download takes a
  free name. App `52bf1279f`: dropping the note also drops the identity in the plan, so the edited
  file is never claimed; the app's part removal after a link left the fallback, which
  `publish_part` already kept apart. App `903becd92`: a published copy (no part left) whose file at
  the name is missing, not a file or another size drops the plan's identity before the note goes
  with the temp folder, so an edit that changes the length is never claimed. App `5e8508c97`: each
  plan entry records the download's SHA-256 before the first move (`finish_job_placing` takes it
  for an older plan); `held_by_plan` claims a file at the planned name only while it has the
  identity and those bytes, unchanged while read, so a same-volume link edited in place is not
  listed. A recovery that forgets the identity saves the job list before the note goes
  (`remove_job_part_dir`), and stale temp folders are removed in `Provider::new`, once every job
  is loaded, so that save holds every job. App `b9ed14d67`: a restart that finds the planned name
  holding the download's identity after its link landed, but before the download went, claims it
  only once its bytes match the saved SHA-256 (`place_saved`); otherwise the plan forgets the
  identity and lists nothing.
  It publishes a finished cross-volume copy by hard link. On volumes without links (EXDEV, ENOTSUP,
  EOPNOTSUPP, EPERM) it holds the name with an exclusively created empty file, marks the note
  `reserved` with its identity (synced), and renames the synced temp copy over it; a file already
  there keeps its bytes. A restart fills an empty holder only for a reserved note, after the plan,
  root and digest checks, and only while the name is still that empty file; an unreserved empty
  file keeps its inode and the download takes a free name. An account auth attaches its
  connection only to the session (bee) it began in, so one that a rollback outlived never joins
  the next.
  A rename across volumes removes the holder and leaves the placement pending. Manual retry finishes the moves of a saved job. On Unix a restart between
  link and unlink recognizes the two names for one file and checks the content before finishing
  the move. Removing a library entry deletes its staged or mirrored file only while that file
  still has the ledger row's size, mtime and SHA-256, and is the same file (dev, inode, size,
  mtime, ctime) after the hash; a replacement keeps its bytes and sidecar (`kept`).
  Stop still reaches the playing TV while the next Play dials it. App `b03ba0a7e`: a Stop-only dial
  (`stop_alone`) holds its TV's entry in `opening`, so a Play to that TV waits for it instead of
  opening a second cast channel beside it, and no attach shares it. App `c0f266ba4`: an approve
  marks the single-use invite `consumed` when it takes the request, so no second device's request
  waits on it during the writer grant; a second scan of a TV QR whose accept still connects joins
  that accept (`DevicePairing::accept`). App `633a680b6`: an account auth that a restart outran,
  on either side, starts again under the open session once it ends (`reauth_if_stale`).
  App `2f2afd74a`: a plan entry whose file was edited in place keeps its SHA-256 when it forgets
  the identity (`held_by_plan`), so a second restart or a retry never claims the edited file; a
  cancel, the vault lock and the close let a later scan start its own accept
  (`DevicePairing::cancel`), each accept fails with its own end reason, and an ended accept opens
  no channel once it finds its TV (`open_pair_proto_channel`'s `ended`). The port's own fixes for
  a Stop whose ten-second bound cuts the Stop-only dial: the dial's connection listener and its
  LAN-first fallback end when the dial is dropped (`Listening`), and a channel open that the
  caller stops waiting on closes (`open_channel`). The app has neither defect: its `connectPeer`
  ends its listener on its own timer, and a late open fails `stillCurrent` and closes in
  `withReceiver`. App `cc64f7bd9`: a cancel, the vault lock or the close that comes after the
  phone connected but before the TV answered the pairing channel closes that channel
  (`open_channel_with` hands it to the accept's `Generation` before it opens), so a scan after it
  opens its own, and the ended accept checks its generation before the offer and the reveal.
- 2026-12-21: `JS_REF` is app `f46774a0a`: app `cc64f7bd9` plus the change of app PR #975 (`2674e4936` on app
  main `fcd76be10`). Its contract change is `src/virtual-webm.js`: the 206 head of a range goes out with its first
  byte, and a range whose upstream fails before that byte answers with the upstream's 4xx or 5xx status (else
  502) and a JSON error, not a closed connection. Ported as `virtual_webm`: `VirtualWebmSession::serve` waits
  for the first byte, and an upstream failure keeps its status as a `VirtualWebmError` inside the `io::Error`
  (`range_whose_upstream_fails_before_its_first_byte_answers_with_a_status`).
  `check.mjs` at that commit: 16 of 16 match.
- 2026-12-21: app PR #967 (`e9708def3`) is ported ahead of `JS_REF`, which does not move here. The search on screen
  stays readable until the lookup ends, others for 10 s (`SearchMode::Cached`). Calls for the same words and id
  share one run while one of them waits, also after the cache dropped it (`State::in_flight`); after 10 s or an
  empty answer the next call starts a clean run (`Run::renew`) that shows no old hit. A second call with no rows
  waits for the relays still asked, within `COLLECT`. A renewed run keeps the old run only for `holders_of`, with the
  relays that still answer it, until its last waiting call settles, the lookup ends or `IDLE` passes. The app
  releases a call in a `finally`; here a
  caller can be dropped mid-wait (the 4 s limit of the unified search), so `RunShare` releases it on drop, and the
  relays it asked still answer the search on screen. `external.prewarm` searches as `SearchMode::Prewarm`, and the
  worker's `searchGlobal` takes `cached`.
- 2026-12-26: app `2de940242` distinguishes a pending Create from a link even after the
  genesis core is lost. The pending marker names the channel, but only the store's writer
  records can authorize creation. A locked pending channel has no writer until unlock.
  `linked_device_own_log`, `locked_start` and `start_replacement` exercise the restart and
  rejection paths. Guest enrollment writes a marker before sealing the seed; an interrupted
  plaintext migration is scrubbed before a replacement can snapshot it. `check.mjs`: 16 of
  16 match. The native mirror and HiveRelay keep their module layout; the app's file split
  does not change the protocol.
