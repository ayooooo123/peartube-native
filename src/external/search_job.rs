//! Release search that streams (`src/external/unified.js` `startUnifiedSearch`,
//! `src/external/search-job.js`): every source starts at once, each on its own deadline, and the
//! merged ranking is available as each answers. No source waits for another.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::watch;

use crate::magnet_index::MagnetHit;

use super::debrid::check_debrid_cache;
use super::indexers::{
    IndexerError, IndexerSearchRequest, active_indexers, dedupe_candidates, indexer_match_spec,
    search_indexer,
};
use super::release_parser::{
    Candidate, MatchSpec, RankedCandidate, extract_info_hash, rank_candidates,
};
use super::store::ExternalConfig;
use super::unified::{
    CandidateExtra, SearchCounts, SearchRequestMeta, build_publish_records, format_peartube_hits,
    format_warnings, merge_and_dedupe_sources, to_unified_public,
};
use super::{CanonicalId, ExternalNode, PearTubeSearchHits, SearchStreamsResponse};

/// `SEARCH_TIMEOUTS`.
#[derive(Debug, Clone, Copy)]
pub struct SearchTimeouts {
    pub peer: Duration,
    pub indexer: Duration,
    pub cache: Duration,
}

pub const SEARCH_TIMEOUTS: SearchTimeouts = SearchTimeouts {
    peer: Duration::from_secs(4),
    indexer: Duration::from_secs(6),
    cache: Duration::from_secs(4),
};

/// A provider that never settles still leaves the search this long after its own timeout.
const DEADLINE_SLACK: Duration = Duration::from_millis(250);

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn hash_key(info_hash: &str, magnet: &str) -> String {
    let h = extract_info_hash(info_hash);
    let h = if h.is_empty() {
        extract_info_hash(magnet)
    } else {
        h
    };
    h.to_lowercase()
}

/// What one search asks, fixed at its start.
pub struct SearchInput {
    pub parsed: CanonicalId,
    pub meta: SearchRequestMeta,
    pub cfg: ExternalConfig,
    pub node: Option<Arc<dyn ExternalNode>>,
    pub include_peartube: bool,
    pub include_p2p: bool,
    pub prefetched_p2p: Option<Vec<MagnetHit>>,
    pub prewarm: bool,
    pub allow_private_urls: bool,
    pub timeouts: SearchTimeouts,
}

#[derive(Default)]
struct State {
    pt: Option<PearTubeSearchHits>,
    p2p_hits: Vec<MagnetHit>,
    ext_rows: Vec<Candidate>,
    errors: Vec<IndexerError>,
    cached_by: HashMap<String, Vec<String>>,
    checked: HashSet<String>,
    /// Sources still answering, in start order, with how many calls each has open.
    pending: Vec<(String, usize)>,
    version: u64,
}

struct Shared {
    parsed: CanonicalId,
    meta: SearchRequestMeta,
    cfg: ExternalConfig,
    spec: MatchSpec,
    can_ask_external: bool,
    allow_private_urls: bool,
    timeouts: SearchTimeouts,
    /// The search budget's end: max(peer, indexer + `DEADLINE_SLACK`) after the start.
    ends_at: Instant,
    state: Mutex<State>,
    version: watch::Sender<u64>,
}

/// What a search has so far: the ranking, the extras the public rows need, and the answer.
pub struct Snapshot {
    pub ranked: Vec<RankedCandidate>,
    pub extras: HashMap<String, CandidateExtra>,
    pub response: SearchStreamsResponse,
}

/// One running search (`startUnifiedSearch`). Cloning shares it.
#[derive(Clone)]
pub struct UnifiedSearch {
    shared: Arc<Shared>,
}

fn add_pending(s: &mut State, label: &str) {
    match s.pending.iter_mut().find(|(l, _)| l == label) {
        Some((_, n)) => *n += 1,
        None => s.pending.push((label.to_owned(), 1)),
    }
}

impl Shared {
    fn begin(&self, label: &str) {
        add_pending(&mut lock(&self.state), label);
    }

    fn finish(&self, label: &str, apply: impl FnOnce(&mut State)) {
        let version = {
            let mut s = lock(&self.state);
            apply(&mut s);
            if let Some(i) = s.pending.iter().position(|(l, _)| l == label) {
                s.pending[i].1 -= 1;
                if s.pending[i].1 == 0 {
                    s.pending.remove(i);
                }
            }
            s.version += 1;
            s.version
        };
        self.version.send_replace(version);
    }
}

impl UnifiedSearch {
    /// Starts every source at once (PearTube, P2P magnet index, each indexer on its own
    /// deadline) and a debrid cache check for each source's hashes as soon as it answers.
    pub fn start(input: SearchInput) -> Self {
        let SearchInput {
            parsed,
            meta,
            cfg,
            node,
            include_peartube,
            include_p2p,
            prefetched_p2p,
            prewarm,
            allow_private_urls,
            timeouts,
        } = input;
        let private_routing = node.as_ref().is_some_and(|n| n.private_routing());
        let can_ask_external = !private_routing || cfg.allow_external_over_clearnet;
        let ix_req = IndexerSearchRequest {
            imdb_id: parsed.imdb_id.clone(),
            media_type: parsed.media_type.clone(),
            title: meta.title.clone(),
            query: meta.query.clone(),
            year: meta.year,
            season: parsed.season,
            episode: parsed.episode,
        };
        let spec = indexer_match_spec(&ix_req);
        let (version, _) = watch::channel(0);
        let shared = Arc::new(Shared {
            parsed,
            meta,
            cfg,
            spec,
            can_ask_external,
            allow_private_urls,
            timeouts,
            ends_at: Instant::now() + timeouts.peer.max(timeouts.indexer + DEADLINE_SLACK),
            state: Mutex::new(State::default()),
            version,
        });
        let job = Self { shared };
        let sh = &job.shared;

        if include_peartube {
            let node = node.clone();
            let parsed = sh.parsed.clone();
            let query = sh.meta.query.clone();
            job.track("PearTube", async move {
                let found = tokio::time::timeout(
                    timeouts.peer,
                    super::search_peartube(node, &parsed, &query, prewarm),
                )
                .await
                .ok();
                move |s: &mut State, _: &UnifiedSearch| {
                    if found.is_some() {
                        s.pt = found;
                    }
                }
            });
        }
        if let Some(hits) = prefetched_p2p {
            let mut s = lock(&sh.state);
            let rows = p2p_rows(&hits);
            s.p2p_hits = hits;
            job.check_cache(&mut s, rows);
        } else if include_p2p && !private_routing && sh.cfg.share_magnet_index {
            let node = node.clone();
            let parsed = sh.parsed.clone();
            let meta = sh.meta.clone();
            job.track("PearTube P2P", async move {
                let hits = tokio::time::timeout(
                    timeouts.peer,
                    super::query_p2p_magnets(node, &parsed, &meta),
                )
                .await
                .unwrap_or_default();
                move |s: &mut State, job: &UnifiedSearch| {
                    let rows = p2p_rows(&hits);
                    s.p2p_hits = hits;
                    job.check_cache(s, rows);
                }
            });
        }
        if can_ask_external {
            for ix in active_indexers(&sh.cfg.indexers) {
                let ix = ix.clone();
                let req = ix_req.clone();
                let spec = sh.spec.clone();
                let ms = u64::try_from(timeouts.indexer.as_millis()).unwrap_or(u64::MAX);
                job.track(&ix.name.clone(), async move {
                    let res = tokio::time::timeout(
                        timeouts.indexer + DEADLINE_SLACK,
                        search_indexer(&ix, &req, ms, allow_private_urls, &spec),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        Err(format!(
                            "timed out after {} ms",
                            (timeouts.indexer + DEADLINE_SLACK).as_millis()
                        ))
                    });
                    move |s: &mut State, job: &UnifiedSearch| match res {
                        Ok(rows) => {
                            s.ext_rows.extend(rows.iter().cloned());
                            job.check_cache(s, rows);
                        }
                        Err(error) => s.errors.push(IndexerError {
                            indexer: ix.name.clone(),
                            indexer_type: ix.indexer_type.clone(),
                            error,
                        }),
                    }
                });
            }
        }

        if !private_routing
            && job.shared.cfg.share_magnet_index
            && let Some(node) = node
        {
            let job = job.clone();
            tokio::spawn(async move {
                job.done().await;
                let snap = job.snapshot(Vec::new());
                let ranked: Vec<RankedCandidate> = snap
                    .ranked
                    .into_iter()
                    .filter(|c| {
                        !c.rejected
                            && snap
                                .extras
                                .get(&c.id)
                                .is_none_or(|ex| ex.source_kind == "external-indexer")
                    })
                    .collect();
                let parsed = &job.shared.parsed;
                // The requested title names a release only for an IMDb lookup; a free-text
                // search's words would label every hit with them.
                let req_title = if parsed.imdb_id.is_empty() {
                    ""
                } else {
                    job.shared.meta.title.as_str()
                };
                let records = build_publish_records(&ranked, &snap.extras, parsed, req_title);
                // Shared with the P2P index in the background; the answer never waits for it.
                if !records.is_empty() {
                    node.publish_magnets(records, false).await.ok();
                }
            });
        }
        job
    }

    /// Runs `work` as source `label`; its result is applied under the lock when it settles.
    fn track<F, A>(&self, label: &str, work: F)
    where
        F: Future<Output = A> + Send + 'static,
        A: FnOnce(&mut State, &UnifiedSearch) + Send + 'static,
    {
        self.shared.begin(label);
        let job = self.clone();
        let label = label.to_owned();
        tokio::spawn(async move {
            let apply = work.await;
            job.shared.finish(&label, |s| apply(s, &job));
        });
    }

    /// `checkCache`: a debrid cache check for the hashes in `rows` not yet asked, counted as
    /// pending in `s` (held by the caller) before the source that found them leaves, so the
    /// search never looks done in between.
    fn check_cache(&self, s: &mut State, rows: Vec<Candidate>) {
        if !self.shared.can_ask_external || self.shared.cfg.debrid.is_empty() {
            return;
        }
        let mut fresh = Vec::new();
        for mut r in rows {
            let h = hash_key(&r.info_hash, &r.magnet);
            if h.is_empty() || !s.checked.insert(h.clone()) {
                continue;
            }
            r.info_hash = h;
            fresh.push(r);
        }
        // A cache check gets only the time left in the search budget; none starts once it is spent.
        let left = self.shared.timeouts.cache.min(
            self.shared
                .ends_at
                .saturating_duration_since(Instant::now()),
        );
        if fresh.is_empty() || left.is_zero() {
            return;
        }
        add_pending(s, "Debrid cache");
        let job = self.clone();
        tokio::spawn(async move { job.run_cache(fresh, left).await });
    }

    async fn run_cache(&self, fresh: Vec<Candidate>, left: Duration) {
        let sh = &self.shared;
        let ms = u64::try_from(left.as_millis()).unwrap_or(u64::MAX).max(1);
        let out = tokio::time::timeout(
            left,
            check_debrid_cache(&sh.cfg.debrid, fresh, ms, sh.allow_private_urls),
        )
        .await
        .unwrap_or_default();
        sh.finish("Debrid cache", |s| {
            for c in out {
                if c.cached && !c.cached_providers.is_empty() {
                    s.cached_by.insert(c.info_hash, c.cached_providers);
                }
            }
        });
    }

    pub fn parsed_id(&self) -> String {
        self.shared.parsed.id.clone()
    }

    /// The search's id and the title and year its candidates are remembered under.
    pub fn cache_meta(&self) -> (CanonicalId, (String, Option<u32>)) {
        let m = &self.shared.meta;
        let title = if m.title.is_empty() {
            m.query.clone()
        } else {
            m.title.clone()
        };
        (self.shared.parsed.clone(), (title, m.year))
    }

    pub fn version(&self) -> u64 {
        lock(&self.shared.state).version
    }

    fn settled(&self) -> bool {
        lock(&self.shared.state).pending.is_empty()
    }

    /// Resolves once every source and cache check has settled.
    pub async fn done(&self) {
        let mut rx = self.shared.version.subscribe();
        while !self.settled() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// `waitFor`: the next change after `since`, or `wait`, or at once when nothing is pending.
    pub async fn wait_for(&self, since: u64, wait: Duration) {
        let mut rx = self.shared.version.subscribe();
        // Elapsed is the normal end of the wait.
        tokio::time::timeout(wait, async {
            loop {
                {
                    let s = lock(&self.shared.state);
                    if s.version > since || s.pending.is_empty() {
                        return;
                    }
                }
                if rx.changed().await.is_err() {
                    return;
                }
            }
        })
        .await
        .ok();
    }

    /// `firstResults`: once anything can be shown (a PearTube hit or a candidate) or every
    /// source is done. `fallback` as in `snapshot`.
    pub async fn first_results(&self, fallback: impl Fn() -> Vec<Candidate>) -> Snapshot {
        loop {
            let v = self.version();
            let snap = self.snapshot(fallback());
            let r = &snap.response;
            if r.pending.is_empty() || !r.candidates.is_empty() || !r.peartube_hits.is_empty() {
                return snap;
            }
            self.wait_for(v, Duration::from_secs(60)).await;
        }
    }

    /// The ranking of what has arrived. `fallback` (cached candidates for the id) stands in
    /// when every indexer failed and none answered.
    pub fn snapshot(&self, fallback: Vec<Candidate>) -> Snapshot {
        let sh = &self.shared;
        let (pt, p2p, mut ext, errors, cached_by, pending, version) = {
            let s = lock(&sh.state);
            (
                s.pt.clone(),
                s.p2p_hits.clone(),
                dedupe_candidates(s.ext_rows.clone()),
                s.errors.clone(),
                s.cached_by.clone(),
                s.pending.iter().map(|(l, _)| l.clone()).collect::<Vec<_>>(),
                s.version,
            )
        };
        if ext.is_empty() && !errors.is_empty() && !sh.parsed.id.is_empty() && !fallback.is_empty()
        {
            ext = fallback;
        }
        let p2p_count = p2p.len();
        let ext_count = ext.len();
        let (mut merged, extras) = merge_and_dedupe_sources(p2p, ext);
        for c in &mut merged {
            if let Some(providers) = cached_by.get(&hash_key(&c.info_hash, &c.magnet)) {
                c.cached = true;
                c.provider_hint = providers.first().cloned().unwrap_or_default();
                c.cached_providers = providers.clone();
            }
        }
        let ranked = rank_candidates(merged, &sh.cfg.ranking, Some(&sh.spec));
        let pt = pt.unwrap_or(PearTubeSearchHits {
            library: Vec::new(),
            global: Vec::new(),
        });
        let peartube_hits = format_peartube_hits(&pt.library, &pt.global);
        let response = SearchStreamsResponse {
            id: sh.parsed.id.clone(),
            imdb_id: sh.parsed.imdb_id.clone(),
            media_type: sh.parsed.media_type.clone(),
            season: sh.parsed.season,
            episode: sh.parsed.episode,
            query: sh.meta.display_query.clone(),
            counts: SearchCounts {
                peartube: peartube_hits.len(),
                p2p_magnets: p2p_count,
                external_indexers: ext_count,
            },
            peartube: pt,
            peartube_hits,
            candidates: ranked
                .iter()
                .map(|r| to_unified_public(r, &extras))
                .collect(),
            warnings: format_warnings(&errors),
            errors,
            home_relay_configured: sh.cfg.home_relay.enabled && !sh.cfg.home_relay.url.is_empty(),
            complete: pending.is_empty(),
            pending,
            version,
            search_id: None,
        };
        Snapshot {
            ranked,
            extras,
            response,
        }
    }
}

fn p2p_rows(hits: &[MagnetHit]) -> Vec<Candidate> {
    hits.iter()
        .map(|h| Candidate {
            info_hash: h.info_hash.clone(),
            magnet: h.magnet.clone(),
            ..Default::default()
        })
        .collect()
}

// ---- Client-facing jobs (`createSearchJobs`) ----

const JOB_TTL: Duration = Duration::from_secs(60);
const MAX_JOBS: usize = 16;
const WAIT: Duration = Duration::from_secs(8);
const WAIT_MAX: Duration = Duration::from_secs(15);

pub struct JobEntry {
    pub job: UnifiedSearch,
    pub at: Instant,
    /// The version whose candidates were last remembered for playback.
    pub remembered: Option<u64>,
}

/// The partial-search fields of a request, removed from it (`partial`, `searchId`, `version`,
/// `waitMs`).
pub struct JobAsk {
    pub partial: bool,
    pub search_id: Option<String>,
    pub version: u64,
    pub wait: Duration,
}

pub fn take_job_ask(req: &mut Value) -> JobAsk {
    let Some(obj) = req.as_object_mut() else {
        return JobAsk {
            partial: false,
            search_id: None,
            version: 0,
            wait: WAIT,
        };
    };
    let partial = obj
        .remove("partial")
        .is_some_and(|v| crate::app_settings::js_truthy(&v));
    let search_id = match obj.remove("searchId") {
        Some(Value::String(s)) => Some(s),
        _ => None,
    };
    let num = |v: Option<Value>| match v {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    let version = num(obj.remove("version"))
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(0.0) as u64;
    let wait = num(obj.remove("waitMs"))
        .filter(|v| v.is_finite() && *v > 0.0)
        .map_or(WAIT, |ms| Duration::from_millis(ms as u64))
        .min(WAIT_MAX);
    JobAsk {
        partial,
        search_id,
        version,
        wait,
    }
}

/// Searches a client follows with `searchId` (`createSearchJobs`): at most `MAX_JOBS`, each
/// kept `JOB_TTL` after its last ask.
#[derive(Default)]
pub struct SearchJobs {
    jobs: Mutex<Vec<(String, JobEntry)>>,
}

impl SearchJobs {
    /// The job `id` names, refreshed; expired ones go first.
    pub fn get(&self, id: &str) -> Option<UnifiedSearch> {
        let mut jobs = lock(&self.jobs);
        let now = Instant::now();
        jobs.retain(|(_, e)| now.duration_since(e.at) <= JOB_TTL);
        let (_, e) = jobs.iter_mut().find(|(k, _)| k == id)?;
        e.at = now;
        Some(e.job.clone())
    }

    /// Keeps `job` under a new random id.
    pub fn add(&self, job: UnifiedSearch) -> String {
        let mut bytes = [0u8; 12];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut bytes);
        let id = crate::protocol::hex_encode(&bytes);
        let mut jobs = lock(&self.jobs);
        if jobs.len() >= MAX_JOBS {
            jobs.remove(0);
        }
        jobs.push((
            id.clone(),
            JobEntry {
                job,
                at: Instant::now(),
                remembered: None,
            },
        ));
        id
    }

    /// Whether `version` of job `id` still needs its candidates remembered; marks it done.
    pub fn should_remember(&self, id: &str, version: u64) -> bool {
        let mut jobs = lock(&self.jobs);
        match jobs.iter_mut().find(|(k, _)| k == id) {
            Some((_, e)) if e.remembered != Some(version) => {
                e.remembered = Some(version);
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A debrid cache check gets only the time left in the search budget,
    /// max(peer, indexer + 250 ms): a stalled provider cannot hold the search open for its own
    /// `cache` timeout (`src/external/unified.js` `endsAt`).
    #[tokio::test]
    async fn a_cache_check_ends_with_the_search_budget() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
                    if !head.starts_with("GET /ix") {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        return;
                    }
                    let body = r#"<rss><channel><item><title>Weeds.S01E01.720p.WEB-DL</title>
                        <torznab:attr name="infohash" value="4444444444444444444444444444444444444444"/>
                        <torznab:attr name="seeders" value="12"/></item></channel></rss>"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    stream.write_all(resp.as_bytes()).await.ok();
                });
            }
        });
        let cfg = ExternalConfig {
            indexers: serde_json::from_value(serde_json::json!([{
                "id": "ix", "type": "torznab", "preset": "", "name": "ix", "enabled": true,
                "priority": 0, "url": format!("http://127.0.0.1:{port}/ix"), "apiKey": "",
                "categories": ""
            }]))
            .expect("indexers"),
            debrid: serde_json::from_value(serde_json::json!([{
                "id": "tb", "type": "torbox", "name": "tb", "enabled": true, "priority": 0,
                "apiKey": "k", "baseUrl": format!("http://127.0.0.1:{port}/tb"),
                "autoClearQueue": false
            }]))
            .expect("debrid"),
            ..Default::default()
        };
        let (parsed, meta) = super::super::unified::prepare_search_request(
            &serde_json::json!({ "query": "Weeds S01E01" }),
        );
        let started = Instant::now();
        let job = UnifiedSearch::start(SearchInput {
            parsed,
            meta,
            cfg,
            node: None,
            include_peartube: false,
            include_p2p: false,
            prefetched_p2p: None,
            prewarm: false,
            allow_private_urls: true,
            timeouts: SearchTimeouts {
                peer: Duration::from_millis(300),
                indexer: Duration::from_millis(300),
                cache: Duration::from_secs(5),
            },
        });
        tokio::time::timeout(Duration::from_secs(8), job.done())
            .await
            .expect("done");
        let took = started.elapsed();
        assert!(
            took < Duration::from_millis(1500),
            "search held open {took:?}"
        );
    }
}
