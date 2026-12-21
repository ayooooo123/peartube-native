use peartube_native::providers::soulseek::place::{LoneTrack, place_single_track};
use peartube_native::providers::soulseek::rank::{PeerFile, rank, share_list};
use peartube_native::providers::soulseek::{
    DEFAULT_LISTEN_PORT, DEFAULT_SHARE_MAX_FILES, SOULSEEK_SEARCH_CAP,
};
use peartube_native::providers::staging::{
    ALBUM_PIN, MIRRORED_LIST, clip_bytes, format_album_dir, is_release_id, safe_segment,
};
use peartube_native::tags::Tags;
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixtures {
    constants: Value,
    release_ids: Vec<ReleaseId>,
    segments: Vec<Segment>,
    clipped: Vec<Clipped>,
    album_dirs: Vec<AlbumDir>,
    placed: Vec<PlacedCase>,
    candidates: Vec<Ranked>,
    browse: Vec<Browsed>,
}
#[derive(Deserialize)]
struct ReleaseId {
    input: String,
    expected: bool,
}
#[derive(Deserialize)]
struct Segment {
    input: Option<String>,
    expected: String,
}
#[derive(Deserialize)]
struct Clipped {
    input: String,
    max: usize,
    expected: String,
}
#[derive(Deserialize)]
struct AlbumDir {
    input: AlbumDirInput,
    expected: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AlbumDirInput {
    artist: String,
    album: String,
    year: Option<u32>,
    #[serde(default)]
    fallback_title: String,
}
#[derive(Deserialize)]
struct PlacedCase {
    input: PlaceInput,
    expected: Value,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlaceInput {
    tags: Option<TagInput>,
    filename: String,
    release: Option<String>,
    track: Option<u32>,
    position: Option<u32>,
    fallback_title: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TagInput {
    album_artist: Option<String>,
    album: Option<String>,
    artist: Option<String>,
    title: Option<String>,
    year: Option<u32>,
    disc: Option<u32>,
    track: Option<u32>,
    mbid: Option<String>,
    discogs: Option<String>,
}
#[derive(Deserialize)]
struct Hit {
    username: String,
    slots: bool,
    queue: u32,
    filename: String,
    size: u64,
    bitrate: Option<u32>,
    sample_rate: Option<u32>,
    bit_depth: Option<u32>,
    length_secs: Option<u32>,
}
#[derive(Deserialize)]
struct Ranked {
    hits: Vec<Hit>,
    cap: usize,
    expected: Value,
}
#[derive(Deserialize)]
struct Browsed {
    records: Vec<Hit>,
    username: String,
    expected: Value,
}

fn peer_files(hits: Vec<Hit>) -> impl Iterator<Item = PeerFile> {
    hits.into_iter().map(|hit| PeerFile {
        username: hit.username,
        slots: hit.slots,
        queue: hit.queue,
        filename: hit.filename,
        size: hit.size,
        bitrate: hit.bitrate,
        sample_rate: hit.sample_rate,
        bit_depth: hit.bit_depth,
        length: hit.length_secs,
    })
}

/// A name as its start and its sizes: the long ones are the cases that count, and two of them
/// side by side do not show where they differ.
fn brief(text: &str) -> String {
    let head: String = text.chars().take(12).collect();
    format!(
        "{head:?} ({} UTF-16 units, {} bytes)",
        text.encode_utf16().count(),
        text.len()
    )
}

/// Every case is run before the test fails, so one run names all that differ.
#[test]
fn soulseek_fixtures() {
    let fixtures: Fixtures =
        serde_json::from_str(include_str!("../fixtures/soulseek-reference.json")).unwrap();
    assert_eq!(
        fixtures.constants,
        json!({
            "SOULSEEK_SEARCH_CAP": SOULSEEK_SEARCH_CAP,
            "DEFAULT_LISTEN_PORT": DEFAULT_LISTEN_PORT,
            "DEFAULT_SHARE_MAX_FILES": DEFAULT_SHARE_MAX_FILES,
            "ALBUM_PIN": ALBUM_PIN,
            "MIRRORED_LIST": MIRRORED_LIST,
        })
    );
    let mut differs: Vec<String> = Vec::new();

    assert!(fixtures.release_ids.len() >= 23);
    for case in fixtures.release_ids {
        if is_release_id(&case.input) != case.expected {
            differs.push(format!(
                "release id {:?}: the app says {}",
                case.input, case.expected
            ));
        }
    }

    assert!(fixtures.segments.len() >= 26);
    for case in fixtures.segments {
        let input = case.input.as_deref().unwrap_or_default();
        let actual = safe_segment(input, "fallback");
        if actual != case.expected {
            differs.push(format!(
                "segment of {}: {} here, {} in the app",
                brief(input),
                brief(&actual),
                brief(&case.expected)
            ));
        }
    }
    assert!(fixtures.clipped.len() >= 13);
    for case in fixtures.clipped {
        let actual = clip_bytes(&case.input, case.max);
        if actual != case.expected {
            differs.push(format!(
                "{} cut to {} bytes: {} here, {} in the app",
                brief(&case.input),
                case.max,
                brief(actual),
                brief(&case.expected)
            ));
        }
    }
    assert!(fixtures.album_dirs.len() >= 6);
    for case in fixtures.album_dirs {
        let input = case.input;
        let actual = format_album_dir(
            &input.artist,
            &input.album,
            input.year,
            &input.fallback_title,
        );
        if actual != case.expected {
            differs.push(format!(
                "album folder of {} / {} / {:?} / {}: {} here, {} in the app",
                brief(&input.artist),
                brief(&input.album),
                input.year,
                brief(&input.fallback_title),
                brief(&actual),
                brief(&case.expected)
            ));
        }
    }

    assert!(fixtures.placed.len() >= 70);
    for case in fixtures.placed {
        let input = case.input;
        let tags = input.tags.map(|tags| Tags {
            container: "flac",
            album_artist: tags.album_artist,
            album: tags.album,
            artist: tags.artist,
            title: tags.title,
            year: tags.year,
            disc: tags.disc,
            track: tags.track,
            mbid: tags.mbid,
            discogs: tags.discogs,
        });
        let placed = place_single_track(LoneTrack {
            tags: tags.as_ref(),
            filename: &input.filename,
            release: input.release.as_deref(),
            track: input.track,
            position: input.position,
            fallback_title: &input.fallback_title,
        });
        let actual = match placed {
            Ok(placed) => json!({
                "folder": placed.folder,
                "file": placed.file,
                "release": placed.release,
                "albumTitle": placed.album_title,
                "trackTitle": placed.track_title,
                "from": placed.from,
            }),
            Err(error) => json!({ "error": error }),
        };
        if actual != case.expected {
            let keys: Vec<&String> = actual
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(key, value)| case.expected.get(key.as_str()) != Some(value))
                .map(|(key, _)| key)
                .collect();
            differs.push(format!(
                "placed {:?}: {keys:?} differ from the app's",
                input.filename
            ));
        }
    }

    // The serialized text is compared, so the order of the keys counts too.
    for case in fixtures.candidates {
        let count = case.hits.len();
        let actual = rank(peer_files(case.hits), case.cap);
        if serde_json::to_string(&actual).unwrap() != serde_json::to_string(&case.expected).unwrap()
        {
            differs.push(format!("ranking of {count} hits, cap {}", case.cap));
        }
    }
    for case in fixtures.browse {
        let actual = share_list(peer_files(case.records), &case.username);
        if serde_json::to_string(&actual).unwrap() != serde_json::to_string(&case.expected).unwrap()
        {
            differs.push(format!("share list of {}", case.username));
        }
    }

    assert!(
        differs.is_empty(),
        "{} cases differ from the app:\n  {}",
        differs.len(),
        differs.join("\n  ")
    );
}

/// The durable job list (`soulseek-jobs.json`): the port writes the app's file key for key, loads a
/// file that the app wrote, and still loads one that an earlier port wrote under its own names.
mod jobs_file {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use std::sync::{Arc, Mutex};

    use peartube_native::acquire::OsRandom;
    use peartube_native::providers::soulseek::client::{
        Backend, Client, ClientFuture, ClientSetup, ClientState, ProgressFn,
    };
    use peartube_native::providers::soulseek::rank::PeerFile;
    use peartube_native::providers::soulseek::{Options, Provider};
    use serde::Deserialize;
    use serde_json::{Value, json};

    const JOBS: &str = "soulseek-jobs.json";
    const NOW: u64 = 1_700_000_000_000;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct JobsFiles {
        plan_saved: String,
        failed: String,
        failed_files: Vec<StoredFile>,
        done: String,
    }

    #[derive(Deserialize, Debug, PartialEq)]
    struct StoredFile {
        path: String,
        text: String,
    }

    fn fixtures() -> JobsFiles {
        let all: Value =
            serde_json::from_str(include_str!("../fixtures/soulseek-reference.json")).unwrap();
        serde_json::from_value(all["jobsFiles"].clone()).unwrap()
    }

    /// A peer that sends `track <filename>` for each file, as the generator's does.
    struct Peer;

    impl Client for Peer {
        fn state(&self) -> ClientState {
            ClientState {
                connected: true,
                logged_in: true,
                listen_port: 0,
            }
        }
        fn login<'a>(
            &'a self,
            _host: &'a str,
            _port: u16,
            _user: &'a str,
            _pass: &'a str,
        ) -> ClientFuture<'a, bool> {
            Box::pin(async { Ok(true) })
        }
        fn search<'a>(&'a self, _query: &'a str, _wait_ms: u64) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn browse<'a>(
            &'a self,
            _user: &'a str,
            _timeout_ms: u64,
        ) -> ClientFuture<'a, Vec<PeerFile>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn download<'a>(
            &'a self,
            _user: &'a str,
            filename: &'a str,
            dest: &'a Path,
            _cancel: Arc<AtomicBool>,
            _progress: ProgressFn,
        ) -> ClientFuture<'a, u64> {
            let data = track(filename);
            let dest = dest.to_path_buf();
            Box::pin(async move {
                std::fs::write(&dest, &data).map_err(|error| error.to_string())?;
                Ok(data.len() as u64)
            })
        }
        fn close(&self) {}
    }

    impl Backend for Peer {
        fn client(&self, _setup: ClientSetup) -> Arc<dyn Client> {
            Arc::new(Peer)
        }
    }

    fn track(filename: &str) -> String {
        format!("track {filename}")
    }

    fn options(storage: &Path) -> Options {
        let mut options = Options::new(
            storage.to_string_lossy(),
            Some(Arc::new(Peer)),
            Arc::new(OsRandom),
            Arc::new(|| NOW),
        );
        options.user = "alice".into();
        options.pass = "hunter2secret".into();
        options.durable = true;
        options
    }

    fn file(path: &str) -> Value {
        json!({ "filename": path, "size": track(path).len() })
    }

    /// The generator's `normalizeJobs`: the storage folder, the random ids (numbered by first
    /// appearance), the temp folder's random name and the files' identities put in words.
    fn normalize(text: &str, storage: &str) -> String {
        let text = text.replace(storage, "<storage>");
        let mut ids: Vec<String> = Vec::new();
        let mut out = String::new();
        let mut rest = text.as_str();
        while !rest.is_empty() {
            if let Some((id, tail)) = rest
                .get(..36)
                .filter(|head| is_uuid_v4(head))
                .zip(rest.get(36..))
            {
                let n = match ids.iter().position(|seen| seen == id) {
                    Some(n) => n,
                    None => {
                        ids.push(id.to_owned());
                        ids.len() - 1
                    }
                };
                out.push_str(&format!("<uuid-{}>", n + 1));
                rest = tail;
                continue;
            }
            const PART: &str = ".slsk-part-";
            if let Some(tail) = rest
                .strip_prefix(PART)
                .filter(|after| {
                    after
                        .get(..6)
                        .is_some_and(|name| name.bytes().all(|b| b.is_ascii_alphanumeric()))
                })
                .and_then(|after| after.get(6..))
            {
                out.push_str(".slsk-part-<part>");
                rest = tail;
                continue;
            }
            const IDENTITY: &str = "\"identity\":\"";
            if let Some((value, tail)) = rest
                .strip_prefix(IDENTITY)
                .and_then(|after| after.split_once('"'))
                && value
                    .split_once(':')
                    .is_some_and(|(dev, ino)| all_digits(dev) && all_digits(ino))
            {
                out.push_str("\"identity\":\"<identity>\"");
                rest = tail;
                continue;
            }
            let mut chars = rest.chars();
            out.extend(chars.next());
            rest = chars.as_str();
        }
        out
    }

    fn all_digits(text: &str) -> bool {
        !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
    }

    fn is_uuid_v4(text: &str) -> bool {
        let hex = |b: &u8| b.is_ascii_digit() || (b'a'..=b'f').contains(b);
        let b = text.as_bytes();
        b.len() == 36
            && [8, 13, 18, 23].iter().all(|&i| b[i] == b'-')
            && b[14] == b'4'
            && matches!(b[19], b'8' | b'9' | b'a' | b'b')
            && b.iter()
                .enumerate()
                .all(|(i, b)| [8, 13, 18, 23].contains(&i) || hex(b))
    }

    /// The other way: words back to a storage folder and fixed ids.
    fn fill(text: &str, storage: &str) -> String {
        let mut text = text.replace("<storage>", storage);
        for n in 1..=9 {
            text = text.replace(
                &format!("<uuid-{n}>"),
                &format!("{n:08}-0000-4000-8000-{n:012}"),
            );
        }
        text
    }

    /// The identity that both engines write for the file at `path`.
    fn set_identity(entry: &mut Value, path: &Path) {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::symlink_metadata(path).expect("the file of the plan");
            entry["identity"] = json!(format!("{}:{}", meta.dev(), meta.ino()));
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            entry.as_object_mut().expect("entry").remove("identity");
        }
    }

    /// Every file under `storage` but the job list, by path (with `/`), with its text.
    fn files_under(storage: &Path) -> Vec<StoredFile> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("folder") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
        let mut paths = Vec::new();
        walk(storage, &mut paths);
        let mut files: Vec<StoredFile> = paths
            .into_iter()
            .filter_map(|path| {
                let rel = path.strip_prefix(storage).expect("under storage");
                let rel = rel
                    .components()
                    .map(|part| part.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                (rel != JOBS).then(|| StoredFile {
                    text: std::fs::read_to_string(&path).expect("text"),
                    path: rel,
                })
            })
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        files
    }

    fn saved(storage: &Path) -> Value {
        serde_json::from_str(&std::fs::read_to_string(storage.join(JOBS)).expect("job list"))
            .expect("json")
    }

    /// The port runs the generator's two placements and writes the app's job list, key for key, at
    /// each step: the plan saved before the first move, the failed placement, and a later one.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_port_writes_the_job_list_the_app_writes() {
        let fixtures = fixtures();
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().to_path_buf();
        let text_of = {
            let storage = storage.clone();
            move || {
                let text = std::fs::read_to_string(storage.join(JOBS)).expect("job list");
                normalize(&text, &storage.to_string_lossy())
            }
        };
        let plan_saved: Arc<Mutex<Option<String>>> = Arc::default();
        let moves = Arc::new(AtomicU32::new(0));
        let mut options = options(&storage);
        options.move_file = Arc::new({
            let (plan_saved, text_of) = (plan_saved.clone(), text_of.clone());
            move |from, to, _part_dir| {
                let n = moves.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    *plan_saved.lock().expect("plan") = Some(text_of());
                }
                if n == 2 {
                    return Err(std::io::Error::other("disk is full"));
                }
                std::fs::rename(from, to)
            }
        });
        let provider = Provider::new(options);
        let failure = provider
            .mirror(
                &json!({
                    "username": "bob", "wait": true,
                    "files": [
                        file("@@m\\Artist\\Album (2001)\\01 - One.flac"),
                        file("@@m\\Artist\\Album (2001)\\02 - Two.flac")
                    ]
                }),
                None,
            )
            .await
            .expect_err("the second move fails");
        assert_eq!(failure.message, "disk is full");
        let plan_saved = plan_saved.lock().expect("plan").clone();
        assert_eq!(
            plan_saved.as_deref(),
            Some(fixtures.plan_saved.as_str()),
            "the plan saved before the first move"
        );
        assert_eq!(text_of(), fixtures.failed, "the failed placement");
        let files: Vec<StoredFile> = files_under(&storage)
            .into_iter()
            .map(|file| StoredFile {
                path: normalize(&file.path, &storage.to_string_lossy()),
                text: file.text,
            })
            .collect();
        assert_eq!(
            files, fixtures.failed_files,
            "the files of the failed placement"
        );
        provider
            .mirror(
                &json!({
                    "username": "carol", "id": "ALBUM:0123456789abcdef0123:S01E09",
                    "releaseId": "01234567-89ab-cdef-0123-456789abcdef", "title": "  My Title  ",
                    "wait": true, "files": [file("@@m\\Other\\Single (1999)\\09 - Nine.flac")]
                }),
                None,
            )
            .await
            .expect("the later placement lands");
        assert_eq!(text_of(), fixtures.done, "after a later placement");
        provider.stop();
    }

    /// A job list that the app wrote (its plan left one track in the download folder) loads, and
    /// the plan puts that track in the album folder and on its list of mirrored files.
    #[tokio::test]
    async fn a_job_list_the_app_wrote_restores_with_its_plan() {
        let fixtures = fixtures();
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path();
        let root = storage.to_string_lossy().into_owned();
        for stored in &fixtures.failed_files {
            let path = storage.join(fill(&stored.path, &root));
            std::fs::create_dir_all(path.parent().expect("parent")).expect("folder");
            std::fs::write(&path, &stored.text).expect("file");
        }
        let mut list: Value = serde_json::from_str(&fill(&fixtures.failed, &root)).expect("json");
        let id = list["jobs"][0]["id"].as_str().expect("id").to_owned();
        let work_dir = storage.join(format!(".slsk-job-{id}"));
        for entry in list["jobs"][0]["placing"]
            .as_array_mut()
            .expect("the app's plan")
        {
            let from = work_dir.join(entry["from"].as_str().expect("from"));
            let at = if from.exists() {
                from
            } else {
                Path::new(entry["root"].as_str().expect("root"))
                    .join(entry["to"].as_str().expect("to"))
            };
            set_identity(entry, &at);
        }
        std::fs::write(storage.join(JOBS), list.to_string()).expect("job list");

        let provider = Provider::new(options(storage));
        let jobs = provider.list_jobs();
        assert_eq!(jobs.len(), 1, "the app's job loads: {jobs:?}");
        assert_eq!(jobs[0]["jobId"], id);
        assert_eq!(jobs[0]["status"], "failed");
        assert_eq!(jobs[0]["saved"], true);
        assert!(
            jobs[0]["error"]
                .as_str()
                .unwrap_or_default()
                .contains("closed before the file reached the library"),
            "{}",
            jobs[0]
        );
        let album = storage.join("staging").join("Artist - Album (2001)");
        assert_eq!(
            std::fs::read_to_string(album.join("02 - Two.flac")).expect("the second track"),
            track("@@m\\Artist\\Album (2001)\\02 - Two.flac"),
            "the plan moved the track left in the download folder"
        );
        let mut listed: Vec<String> = serde_json::from_str(
            &std::fs::read_to_string(album.join(".peartube-mirrored.json")).expect("list"),
        )
        .expect("json");
        listed.sort();
        assert_eq!(listed, ["01 - One.flac", "02 - Two.flac"]);
        assert!(!work_dir.exists(), "the download folder is gone");
        let job = &saved(storage)["jobs"][0];
        assert!(job.get("placing").is_none(), "the plan is done: {job}");
        assert_eq!(
            job["completedFiles"],
            json!(["01 - One.flac", "02 - Two.flac"])
        );
        provider.stop();
    }

    /// A job list that an earlier port wrote under its own names still loads, with every field,
    /// and is written again under the app's names.
    #[tokio::test]
    async fn a_job_list_an_earlier_port_wrote_still_restores() {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path();
        let id = "00000007-0000-4000-8000-000000000007";
        let work_dir = storage.join(format!(".slsk-job-{id}"));
        std::fs::create_dir_all(&work_dir).expect("download folder");
        std::fs::write(work_dir.join("09 - Nine.flac"), "nine").expect("download");
        let staging = storage.join("staging").to_string_lossy().into_owned();
        let legacy = json!({ "version": 1, "jobs": [{
            "id": id,
            "request": {
                "username": "carol", "caller_id": "album:0123456789abcdef0123:s01e09",
                "release": "album:0123456789abcdef0123", "title": "My Title", "artist": "Some Artist",
                "album": "Some Album", "track": 9
            },
            "items": [{ "filename": "@@m\\Other\\Single (1999)\\09 - Nine.flac", "base": "09 - Nine.flac", "size": 4 }],
            "completed_files": ["09 - Nine.flac"],
            "status": "failed", "created": NOW, "updated": NOW, "bytes": 4, "total": 4,
            "file": "09 - Nine.flac", "file_index": 1, "error": "disk is full", "note": null,
            "transient_failure": true, "auto_resumes": 2, "saved": true,
            "placing": [{ "from": "09 - Nine.flac", "to": "Other - Single (1999)/09 - Nine.flac", "root": staging }]
        }]});
        std::fs::write(storage.join(JOBS), legacy.to_string()).expect("job list");

        let provider = Provider::new(options(storage));
        let jobs = provider.list_jobs();
        assert_eq!(jobs.len(), 1, "the earlier port's job loads: {jobs:?}");
        assert_eq!(jobs[0]["title"], "My Title");
        assert_eq!(jobs[0]["status"], "failed");
        assert_eq!(
            std::fs::read_to_string(storage.join("staging/Other - Single (1999)/09 - Nine.flac"))
                .expect("placed"),
            "nine",
            "its plan placed the track"
        );
        let job = &saved(storage)["jobs"][0];
        assert_eq!(
            job["request"],
            json!({
                "username": "carol", "callerId": "album:0123456789abcdef0123:s01e09",
                "callerRelease": "album:0123456789abcdef0123", "rawTitle": "My Title",
                "callerTrack": 9, "artist": "Some Artist", "album": "Some Album"
            })
        );
        assert_eq!(job["completedFiles"], json!(["09 - Nine.flac"]));
        assert_eq!(job["fileIndex"], 1);
        assert_eq!(job["transientFailure"], true);
        assert_eq!(job["autoResumes"], 2);
        assert!(job.get("completed_files").is_none(), "{job}");
        provider.stop();
    }
}
