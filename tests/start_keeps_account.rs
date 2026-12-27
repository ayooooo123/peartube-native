//! A phrase, seed or channel key left in an app's settings.json must never replace the account
//! saved on the device: the app's `test/start-keeps-account.test.js` and
//! `test/saved-account.test.js`. Every case drives the production backend in a process of its own,
//! with the calls that an app makes, and a kill is an abort of that process. Accounts are made up;
//! a failure names an account, never a seed or a phrase.
#![cfg(unix)]

use std::ffi::{CStr, c_char, c_int};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use peartube_native::backend::Backend;
use peartube_native::mnemonic::{derive_identity, generate_mnemonic};
use serde_json::{Value, json};

/// The file name whose next rename ends this process, and whether it ends before the rename.
static ARMED: Mutex<Option<(String, bool)>> = Mutex::new(None);

#[cfg(target_os = "linux")]
const AT_FDCWD: c_int = -100;
#[cfg(not(target_os = "linux"))]
const AT_FDCWD: c_int = -2;

unsafe extern "C" {
    fn renameat(from_dir: c_int, from: *const c_char, to_dir: c_int, to: *const c_char) -> c_int;
}

/// `std::fs::rename` in this test binary: a state file's write takes effect here, so a kill just
/// before or just after it is a kill at each side of that write.
///
/// # Safety
/// As libc's `rename`: both are valid C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn rename(from: *const c_char, to: *const c_char) -> c_int {
    let name = unsafe { CStr::from_ptr(to) }.to_string_lossy().into_owned();
    let hit = ARMED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .filter(|(file, _)| Path::new(&name).ends_with(file))
        .map(|(_, before)| *before);
    if hit == Some(true) {
        std::process::abort();
    }
    let done = unsafe { renameat(AT_FDCWD, from, AT_FDCWD, to) };
    if hit == Some(false) {
        std::process::abort();
    }
    done
}

/// A normal shutdown must also keep the account across processes. Only the child
/// reads stdin; the parent uses the same protocol as the interrupted starts below.
#[test]
fn a_clean_restart_keeps_the_account() {
    if std::env::var_os("PEARTUBE_TEST_ENGINE_CHILD").is_some() {
        return engine_child();
    }
    let device = Device::new();
    let account = Account::new("initial");
    let mut app = device.open();
    app.start(&account.created(), &json!({})).expect("create");
    app.close();
    let mut again = device.open();
    let report = again.start(&unnamed(), &json!({})).expect("restart");
    assert!(report["accountChannel"] == account.channel);
    assert_eq!(device.saved_name(&[&account]), "initial");
    again.close();
}

/// Lines of standard input are backend calls; `{ "arm": { file, when } }` arms the kill.
fn engine_child() {
    let backend = Backend::spawn(json!({ "apiPort": 0 }), |line| {
        let mut out = std::io::stdout().lock();
        out.write_all(line.as_bytes()).expect("the test reads");
        out.flush().expect("the test reads");
    })
    .expect("backend starts");
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("a line");
        let call: Value = serde_json::from_str(&line).expect("a JSON line");
        if let Some(arm) = call.get("arm") {
            let file = arm["file"].as_str().expect("file").to_owned();
            *ARMED.lock().unwrap_or_else(PoisonError::into_inner) =
                Some((file, arm["when"] == "before"));
        } else {
            backend.send(&line).expect("send");
        }
    }
    backend.shutdown();
}

struct Engine {
    process: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<Value>,
    next: u64,
    trackers: PathBuf,
}

const DIED: &str = "the engine died";

impl Engine {
    fn post(&mut self, message: &Value) {
        let stdin = self.stdin.as_mut().expect("open");
        writeln!(stdin, "{message}").expect("write");
    }

    fn arm(&mut self, file: &str, when: &str) {
        self.post(&json!({ "arm": { "file": file, "when": when } }));
    }

    fn send(&mut self, method: &str, params: Value) -> u64 {
        self.next += 1;
        self.post(&json!({ "id": self.next, "method": method, "params": params }));
        self.next
    }

    fn call(&mut self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.send(method, params);
        loop {
            let line = match self.lines.recv_timeout(Duration::from_secs(60)) {
                Ok(line) => line,
                Err(RecvTimeoutError::Disconnected) => return Err(DIED.to_owned()),
                Err(RecvTimeoutError::Timeout) => panic!("no answer to {method}"),
            };
            if line["id"] != json!(id) {
                continue;
            }
            return match line.get("error").filter(|error| !error.is_null()) {
                Some(error) => Err(error
                    .as_str()
                    .map_or_else(|| error.to_string(), str::to_owned)),
                None => Ok(line["result"].clone()),
            };
        }
    }

    /// A start with these settings; `extra` holds the parameters beside them.
    fn start(&mut self, settings: &Value, extra: &Value) -> Result<Value, String> {
        let mut params = json!({
            "trackersDir": self.trackers,
            "defaultFolder": "node",
            "settings": { "lanDiscovery": false, "bootstrap": [] },
        });
        for (key, value) in settings.as_object().expect("settings") {
            params["settings"][key] = value.clone();
        }
        for (key, value) in extra.as_object().expect("extra") {
            params[key] = value.clone();
        }
        self.call("start", params)
    }

    fn kill(mut self) {
        self.process.kill().expect("kill the engine");
        self.process.wait().expect("the engine's exit");
    }

    fn close(mut self) {
        self.stdin = None;
        self.process.wait().expect("the engine's exit");
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        // No panic here: a failed test may be unwinding.
        if let Err(error) = self.process.kill().and_then(|()| self.process.wait()) {
            eprintln!("the engine may still run: {error}");
        }
    }
}

struct Device {
    root: tempfile::TempDir,
    /// The settings.json that the app last saved.
    settings: Value,
}

impl Device {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().expect("tempdir"),
            settings: json!({}),
        }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.root.path().join("node").join(name)
    }

    fn open(&self) -> Engine {
        let mut process = Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "a_clean_restart_keeps_the_account",
                "--exact",
                "--nocapture",
            ])
            .env("PEARTUBE_TEST_ENGINE_CHILD", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("engine starts");
        let stdout = process.stdout.take().expect("stdout");
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                // The test harness prints lines of its own.
                let Some(at) = line.find('{') else { continue };
                if let Ok(value) = serde_json::from_str(&line[at..]) {
                    // The test has dropped its engine, so nobody reads further.
                    if tx.send(value).is_err() {
                        break;
                    }
                }
            }
        });
        Engine {
            stdin: process.stdin.take(),
            process,
            lines,
            next: 0,
            trackers: self.root.path().to_owned(),
        }
    }

    fn saved(&self) -> Value {
        serde_json::from_slice(&fs::read(self.file("identity.json")).expect("identity.json"))
            .expect("JSON")
    }

    fn saved_name(&self, accounts: &[&Account]) -> &'static str {
        let saved = self.saved();
        accounts
            .iter()
            .find(|account| saved["masterSeed"] == json!(account.seed))
            .map_or("unknown account", |account| account.name)
    }

    fn keeps(&self, seed: &str) -> bool {
        self.saved()["previousSeeds"]
            .as_array()
            .is_some_and(|kept| kept.iter().any(|value| value == seed))
    }

    /// Every plain file beside the log stores that holds `seed`.
    fn plain_copies(&self, seed: &str) -> Vec<String> {
        fs::read_dir(self.root.path().join("node"))
            .expect("node folder")
            .map(|entry| entry.expect("entry"))
            .filter(|entry| entry.file_type().expect("type").is_file())
            .filter(|entry| {
                let bytes = fs::read(entry.path()).expect("read");
                bytes.windows(seed.len()).any(|at| at == seed.as_bytes())
            })
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect()
    }
}

struct Account {
    name: &'static str,
    phrase: String,
    seed: String,
    channel: String,
}

impl Account {
    fn new(name: &'static str) -> Self {
        let phrase = generate_mnemonic(12);
        let vault = derive_identity(&phrase).expect("derive");
        Self {
            name,
            seed: vault.master_seed_hex(),
            channel: vault.channel_key.clone(),
            phrase,
        }
    }

    fn linked(&self) -> Value {
        json!({ "tracker": self.channel, "mnemonic": "" })
    }

    fn words(&self) -> Value {
        json!({ "tracker": "", "mnemonic": self.phrase })
    }

    fn both(&self) -> Value {
        json!({ "tracker": self.channel, "mnemonic": self.phrase })
    }

    fn created(&self) -> Value {
        json!({ "tracker": self.channel, "mnemonic": self.phrase, "found": true })
    }

    fn seed(&self) -> Value {
        json!({ "masterSeed": self.seed })
    }
}

fn unnamed() -> Value {
    json!({ "tracker": "", "mnemonic": "" })
}

fn asked() -> Value {
    json!({ "replaceAccount": true })
}

fn vault_pass() -> Value {
    json!({ "passphrase": "made up pass", "iterations": 10_000 })
}

/// v0.5.0 kept the phrase typed into Settings in settings.json.
fn device_with_old_phrase(old: &Account) -> (Device, Engine) {
    let mut device = Device::new();
    device.settings = old.both();
    let mut app = device.open();
    app.start(&device.settings, &json!({})).expect("start");
    assert_eq!(device.saved_name(&[old]), "old");
    (device, app)
}

/// One step of an app: a call, the app's settings.json write, or a call that answers only when
/// another device of the account admits this one.
enum Step {
    Start(Value, Value),
    Save(Value),
    Claim(Value),
    Sent(Value),
}

fn asked_with_seed(account: &Account) -> Value {
    json!({ "masterSeed": account.seed, "replaceAccount": true })
}

type Order = (&'static str, fn(&Account) -> Vec<Step>);

/// Every app: the engine saves the account, then the app its settings, then the claim.
const ORDERS: [Order; 2] = [
    ("link", |a| {
        vec![
            Step::Start(a.linked(), asked_with_seed(a)),
            Step::Save(a.linked()),
            Step::Sent(a.seed()),
        ]
    }),
    ("restore from typed words", |a| {
        vec![
            Step::Start(a.words(), asked()),
            Step::Save(a.linked()),
            Step::Sent(json!({ "mnemonic": a.phrase })),
        ]
    }),
];

/// The orders of the apps before this rule. None of them sends the mark.
const OLD_ORDERS: [Order; 6] = [
    ("Android phone, link", |a| {
        vec![
            Step::Claim(a.seed()),
            Step::Start(a.linked(), a.seed()),
            Step::Sent(a.seed()),
            Step::Save(a.linked()),
        ]
    }),
    ("Android phone, restore", |a| {
        vec![
            Step::Claim(json!({ "mnemonic": a.phrase })),
            Step::Start(a.both(), json!({})),
            Step::Sent(json!({ "mnemonic": a.phrase })),
            Step::Save(a.linked()),
        ]
    }),
    ("iPhone, link", |a| {
        vec![
            Step::Save(a.linked()),
            Step::Start(a.linked(), a.seed()),
            Step::Sent(a.seed()),
        ]
    }),
    ("iPhone, restore", |a| {
        vec![
            Step::Save(unnamed()),
            Step::Start(a.words(), a.seed()),
            Step::Save(a.linked()),
            Step::Start(a.linked(), a.seed()),
            Step::Sent(a.seed()),
        ]
    }),
    ("Mac, link", |a| {
        vec![
            Step::Save(a.linked()),
            Step::Start(a.linked(), a.seed()),
            Step::Sent(a.seed()),
        ]
    }),
    ("Mac, restore", |a| {
        vec![
            Step::Save(a.linked()),
            Step::Start(a.both(), json!({})),
            Step::Sent(json!({ "mnemonic": a.phrase })),
        ]
    }),
];

fn run(device: &mut Device, app: &mut Engine, steps: Vec<Step>) -> Result<(), String> {
    for step in steps {
        match step {
            Step::Start(settings, extra) => {
                app.start(&settings, &extra)?;
            }
            Step::Save(settings) => device.settings = settings,
            Step::Claim(secret) => {
                app.call("claimDevice", secret)?;
            }
            Step::Sent(secret) => {
                app.send("claimDevice", secret);
                std::thread::sleep(Duration::from_millis(300));
            }
        }
    }
    Ok(())
}

/// The account on disk at the kill is the account after the next start, whatever settings.json
/// still says.
fn restart_keeps_account(
    case: &str,
    device: &Device,
    old: &Account,
    next: &Account,
    whole: bool,
) -> &'static str {
    let at_kill = device.saved_name(&[old, next]);
    assert_ne!(at_kill, "unknown account", "{case}");
    let mut again = device.open();
    let report = again.start(&device.settings, &json!({})).expect(case);
    assert_eq!(
        device.saved_name(&[old, next]),
        at_kill,
        "{case}: the saved account stays"
    );
    let own = if at_kill == "old" { old } else { next };
    assert!(
        report["accountChannel"] == own.channel,
        "{case}: the status names the saved account"
    );
    if whole {
        assert!(
            report["channel"] == own.channel,
            "{case}: account and channel are one"
        );
    }
    again.close();
    at_kill
}

#[test]
fn a_link_or_restore_killed_at_any_step_keeps_one_whole_account() {
    for (order, steps) in ORDERS {
        let count = steps(&Account::new("new")).len();
        for last in 1..=count {
            let case = format!("{order}: killed after step {last}");
            let (old, next) = (Account::new("old"), Account::new("new"));
            let (mut device, mut app) = device_with_old_phrase(&old);
            let taken = steps(&next).into_iter().take(last).collect();
            run(&mut device, &mut app, taken).expect(&case);
            app.kill();
            assert_eq!(
                restart_keeps_account(&case, &device, &old, &next, true),
                "new",
                "{case}"
            );
            assert!(device.keeps(&old.seed), "{case}: the old seed is kept");
        }
        for (when, expected) in [("before", "old"), ("after", "new")] {
            let case = format!("{order}: killed just {when} identity.json is written");
            let (old, next) = (Account::new("old"), Account::new("new"));
            let (mut device, mut app) = device_with_old_phrase(&old);
            app.arm("identity.json", when);
            assert_eq!(
                run(&mut device, &mut app, steps(&next)),
                Err(DIED.to_owned()),
                "{case}"
            );
            assert_eq!(
                restart_keeps_account(&case, &device, &old, &next, true),
                expected,
                "{case}"
            );
        }
    }
}

/// The older order can leave the new channel key beside the old account; the status shows it, the
/// seed is safe.
#[test]
fn the_older_app_orders_killed_at_any_step_keep_the_saved_account() {
    for (order, steps) in OLD_ORDERS {
        let count = steps(&Account::new("new")).len();
        for last in 1..=count {
            let case = format!("old order, {order}: killed after step {last}");
            let (old, next) = (Account::new("old"), Account::new("new"));
            let (mut device, mut app) = device_with_old_phrase(&old);
            let taken = steps(&next).into_iter().take(last).collect();
            run(&mut device, &mut app, taken).expect(&case);
            app.kill();
            restart_keeps_account(&case, &device, &old, &next, false);
        }
    }
}

#[test]
fn a_start_with_another_secret_and_no_mark_keeps_the_saved_account() {
    let (old, next) = (Account::new("old"), Account::new("new"));
    let (device, mut app) = device_with_old_phrase(&old);
    for (settings, extra) in [(next.linked(), next.seed()), (next.words(), json!({}))] {
        let report = app.start(&settings, &extra).expect("start");
        assert_eq!(report["settingsAccount"], "different");
        assert!(report["accountChannel"] == old.channel);
        assert_eq!(device.saved_name(&[&old, &next]), "old");
        assert!(device.saved().get("previousSeeds").is_none());
    }
    app.close();
}

#[test]
fn create_replaces_only_an_account_that_nobody_used() {
    let device = Device::new();
    let mut app = device.open();
    app.start(&unnamed(), &json!({})).expect("start");
    let auto = device.saved();
    assert!(auto["autoAccount"].is_string());
    let (first, second) = (Account::new("first"), Account::new("second"));
    app.arm("identity.json", "after");
    assert_eq!(
        app.start(&first.created(), &json!({})),
        Err(DIED.to_owned())
    );
    assert!(device.keeps(auto["masterSeed"].as_str().expect("seed")));
    assert!(device.saved().get("autoAccount").is_none());

    let mut again = device.open();
    let before = fs::read(device.file("identity.json")).expect("read");
    let refused = again
        .start(&second.created(), &json!({}))
        .expect_err("refused");
    assert!(refused.contains("ACCOUNT_EXISTS"));
    assert!(fs::read(device.file("identity.json")).expect("read") == before);
    // Continue with the channel that is on the device, or a new one after a clear question.
    let report = again.start(&unnamed(), &json!({})).expect("continue");
    assert!(report["channel"] == first.channel);
    let report = again.start(&second.created(), &asked()).expect("replace");
    assert!(report["channel"] == second.channel);
    assert!(device.keeps(&first.seed));
    again.close();
}

#[test]
fn a_use_of_the_account_ends_the_unused_mark_before_it_takes_effect() {
    let uri = peartube_native::mnemonic::format_access_uri(&"cd".repeat(32), 1, &"ef".repeat(32));
    let uses = [
        (
            "accountPut",
            json!({ "key": "prefs:network", "value": { "a": 1 } }),
        ),
        ("rotateEpoch", json!({})),
        ("openUri", json!({ "uri": uri })),
        ("vaultSetup", vault_pass()),
    ];
    for (method, params) in uses {
        for when in ["before", "after"] {
            let device = Device::new();
            let mut app = device.open();
            app.start(&unnamed(), &json!({})).expect("start");
            let auto = device.saved();
            app.arm("identity.json", when);
            assert_eq!(
                app.call(method, params.clone()),
                Err(DIED.to_owned()),
                "{method} {when}"
            );
            let saved = device.saved();
            assert!(saved["masterSeed"] == auto["masterSeed"], "{method} {when}");
            assert_eq!(
                saved.get("autoAccount").is_some(),
                when == "before",
                "{method} {when}"
            );
            let created = device
                .open()
                .start(&Account::new("mine").created(), &json!({}));
            match created {
                Ok(_) => assert_eq!(when, "before", "{method}"),
                Err(error) => {
                    assert_eq!(when, "after", "{method}: {error}");
                    assert!(error.contains("ACCOUNT_EXISTS"), "{method}: {error}");
                }
            }
        }
    }
}

#[test]
fn new_words_are_made_only_where_create_can_use_them() {
    let device = Device::new();
    let words = |app: &mut Engine, extra: Value| {
        let mut params = json!({ "storageDir": device.root.path().join("node") });
        for (key, value) in extra.as_object().expect("extra") {
            params[key] = value.clone();
        }
        app.call("generateRecoveryPhrase", params).map(|_| ())
    };
    let mut app = device.open();
    words(&mut app, json!({})).expect("no folder yet");
    app.start(&unnamed(), &json!({})).expect("start");
    words(&mut app, json!({})).expect("an account that nobody used");
    app.start(&Account::new("mine").created(), &json!({}))
        .expect("create");
    app.kill();
    let mut again = device.open();
    assert!(
        words(&mut again, json!({}))
            .expect_err("used")
            .contains("ACCOUNT_EXISTS")
    );
    words(&mut again, asked()).expect("the person was asked");
    fs::write(device.file("identity.json"), "{ \"masterSeed\": ").expect("write");
    assert!(
        words(&mut again, json!({}))
            .expect_err("unreadable")
            .contains("cannot read")
    );
}

#[test]
fn an_account_that_cannot_be_read_is_refused_whatever_the_start_asks() {
    let (old, next) = (Account::new("old"), Account::new("new"));
    let (device, app) = device_with_old_phrase(&old);
    app.close();
    let bad = "{ \"masterSeed\": ";
    for file in ["identity.json", "vault.enc"] {
        let kept = fs::read(device.file(file)).ok();
        fs::write(device.file(file), bad).expect("write");
        for (settings, extra) in [
            (next.words(), json!({})),
            (next.created(), json!({})),
            (next.words(), asked()),
        ] {
            assert!(device.open().start(&settings, &extra).is_err(), "{file}");
            assert_eq!(fs::read_to_string(device.file(file)).expect("read"), bad);
        }
        if let Some(kept) = kept {
            fs::write(device.file(file), kept).expect("write");
        }
    }
}

#[test]
fn a_vault_keeps_the_account_while_locked_and_the_old_seed_when_open() {
    let (old, next) = (Account::new("old"), Account::new("new"));
    let (device, mut app) = device_with_old_phrase(&old);
    let set = app.call("vaultSetup", vault_pass()).expect("vault");
    let vmk = set["vmkHex"].as_str().expect("vmkHex").to_owned();
    app.close();
    let bytes = || fs::read(device.file("vault.enc")).expect("vault.enc");
    let before = bytes();

    let mut locked = device.open();
    let report = locked
        .start(&next.words(), &json!({}))
        .expect("locked start");
    assert_eq!(report["settingsAccount"], "locked");
    assert!(report["channel"] == old.channel);
    for (settings, extra) in [(next.created(), json!({})), (next.words(), asked())] {
        let refused = device.open().start(&settings, &extra).expect_err("locked");
        assert!(refused.contains("vault_locked"), "{refused}");
    }
    assert!(bytes() == before, "vault.enc is as it was");
    locked.close();

    let mut open = device.open();
    let key = json!({ "vaultKey": vmk });
    let report = open.start(&next.words(), &key).expect("unlocked start");
    assert_eq!(report["settingsAccount"], "different");
    let ask = json!({ "vaultKey": vmk, "replaceAccount": true });
    let report = open.start(&next.words(), &ask).expect("replace");
    assert!(report["accountChannel"] == next.channel);
    assert!(device.plain_copies(&old.seed).is_empty());
    assert!(device.plain_copies(&next.seed).is_empty());
    let report = open.start(&old.words(), &key).expect("the old words again");
    assert_eq!(report["settingsAccount"], "kept");
    let report = open.start(&old.words(), &ask).expect("undo");
    assert!(report["accountChannel"] == old.channel);
    let answer = open
        .call("identity", json!({}))
        .expect("identity")
        .to_string();
    assert!(!answer.contains(&next.seed), "no seed in the answer");
    open.close();
}

/// With a vault the words go into vault.enc and the founder record into identity.json: a kill at
/// each write leaves the whole old account or the whole new one, and the new one is founded.
#[test]
fn create_over_a_vault_killed_at_each_write_leaves_one_whole_account() {
    for (file, when, expected) in [
        ("identity.json", "after", "old"),
        ("vault.enc", "before", "old"),
        ("vault.enc", "after", "new"),
    ] {
        let case = format!("killed just {when} the write of {file}");
        let (old, next) = (Account::new("old"), Account::new("new"));
        let device = Device::new();
        let mut app = device.open();
        app.start(&old.created(), &json!({})).expect(&case);
        let set = app.call("vaultSetup", vault_pass()).expect(&case);
        let key = json!({ "vaultKey": set["vmkHex"] });
        let ask = json!({ "vaultKey": set["vmkHex"], "replaceAccount": true });
        app.arm(file, when);
        assert_eq!(
            app.start(&next.created(), &ask),
            Err(DIED.to_owned()),
            "{case}"
        );

        let mut again = device.open();
        let report = again.start(&unnamed(), &key).expect(&case);
        let opened = [&old, &next]
            .into_iter()
            .find(|a| report["channel"] == a.channel);
        assert_eq!(opened.map(|a| a.name), Some(expected), "{case}");
        assert_eq!(
            report["writable"], true,
            "{case}: this device founded the channel that opens"
        );
        let row = json!({ "key": "prefs:network", "value": { "a": 1 } });
        again.call("accountPut", row).expect(&case);
        again.close();
    }
}

/// A missing channel is not an empty one: opening it by key would strand the creator without a signer.
async fn channel_blocks(device: &Device, account: &Account) -> Option<u64> {
    let key = peartube_native::node::meta_helpers::parse_hex32(&account.channel).expect("channel");
    let store = corestore::Corestore::open(&device.file("corestore")).expect("store");
    let present = store
        .storage()
        .has_core(&hypercore::crypto::discovery_key(&key))
        .expect("probe");
    let length = if present {
        let log = store
            .get(corestore::GetOptions::key(key))
            .await
            .expect("log");
        let length = log.length();
        log.close();
        Some(length)
    } else {
        None
    };
    store.close().await;
    length
}

/// `test/create-keeps-words.test.js`: kill the replacement process immediately after vault.enc.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn locked_starts_after_a_killed_create_over_a_vault_wait_for_unlock() {
    for same_process in [true, false] {
        let (a, b) = (Account::new("first"), Account::new("replacement"));
        let device = Device::new();
        let mut app = device.open();
        app.start(&a.created(), &json!({})).expect("create A");
        let setup = app.call("vaultSetup", vault_pass()).expect("seal A");
        let key = json!({ "vaultKey": setup["vmkHex"] });
        let replace = json!({ "vaultKey": setup["vmkHex"], "replaceAccount": true });
        app.arm("vault.enc", "after");
        assert_eq!(app.start(&b.created(), &replace), Err(DIED.to_owned()));
        let saved = device.saved();
        assert_eq!(saved["founded"], a.channel);
        assert_eq!(saved["newChannel"], b.channel);
        let sealed = fs::read(device.file("vault.enc")).expect("vault");
        let before = channel_blocks(&device, &a).await;
        assert!(before.is_some_and(|blocks| blocks > 0));

        let start_locked = |engine: &mut Engine| {
            let status = engine.start(&unnamed(), &json!({})).expect("locked start");
            assert_eq!(status["channel"], b.channel);
            assert_eq!(status["writer"], "");
            assert_eq!(status["writable"], false);
            assert_eq!(status["channelProblem"], "waits-for-vault-unlock");
        };
        let mut locked = device.open();
        start_locked(&mut locked);
        locked.close();
        assert!(device.saved() == saved, "locked start changed the identity");
        assert!(fs::read(device.file("vault.enc")).expect("vault") == sealed);
        assert_eq!(channel_blocks(&device, &a).await, before);
        assert_eq!(channel_blocks(&device, &b).await, None);

        let mut again = device.open();
        let status = if same_process {
            start_locked(&mut again);
            again
                .call("vaultUnlock", json!({ "vmkHex": setup["vmkHex"] }))
                .expect("unlock");
            again.call("status", json!({})).expect("status")
        } else {
            again.start(&unnamed(), &key).expect("unlocked restart")
        };
        assert_eq!(status["channel"], b.channel);
        assert_eq!(status["writer"], b.channel);
        assert_eq!(status["writable"], true);
        assert_eq!(status["channelProblem"], "");
        again.call("rotateEpoch", json!({})).expect("write as B");
        again.close();
        assert_eq!(device.saved()["founded"], b.channel);
        assert!(channel_blocks(&device, &b).await.is_some_and(|n| n > 1));
        assert_eq!(channel_blocks(&device, &a).await, before);
    }
}

/// The restored account's other device is gone: a new channel after a clear question, then the old
/// words again. Both seeds stay.
#[test]
fn a_new_channel_after_a_lost_phone_keeps_the_old_words_usable() {
    let (lost, mine) = (Account::new("lost"), Account::new("mine"));
    let device = Device::new();
    let mut app = device.open();
    app.start(&unnamed(), &json!({})).expect("first launch");
    app.start(&lost.words(), &asked()).expect("restore");
    let refused = app
        .start(&mine.created(), &json!({}))
        .expect_err("no question yet");
    assert!(refused.contains("ACCOUNT_EXISTS"), "{refused}");
    let report = app.start(&mine.created(), &asked()).expect("new channel");
    assert!(report["channel"] == mine.channel);
    assert!(device.keeps(&lost.seed), "the old seed is kept");
    let report = app
        .start(&lost.words(), &asked())
        .expect("the old words again");
    assert!(report["channel"] == lost.channel);
    assert!(report["accountChannel"] == lost.channel);
    assert!(device.keeps(&mine.seed), "the new one too");
    app.close();
}

/// A relay, a follower or a granted writer names another channel on purpose; only a key that an
/// earlier account left behind does not open.
#[test]
fn only_a_channel_key_left_behind_is_not_opened() {
    let (old, next, other) = (
        Account::new("old"),
        Account::new("new"),
        Account::new("other"),
    );
    let (device, app) = device_with_old_phrase(&old);
    app.close();
    let mut app = device.open();
    for _ in 0..2 {
        let report = app.start(&other.linked(), &json!({})).expect("follow");
        assert!(report["channel"] == other.channel);
        assert!(report["accountChannel"] == old.channel);
    }
    app.start(&next.words(), &asked()).expect("replace");
    for left in [&old, &other] {
        let report = app.start(&left.linked(), &json!({})).expect("start");
        assert!(report["channel"] == next.channel, "{}", left.name);
    }
    app.close();
}
