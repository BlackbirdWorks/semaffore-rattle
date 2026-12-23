//! The cache directory (semaphore `internal/statedir`, layout 1): `VERSION`, `LOCK`, `snapshot.json` (an envelope
//! with the document of the served objects and a digest of all of it) and `objects/<sha256>`. Directories are 0700,
//! files 0600, every file is renamed into place, and nothing that does not verify is returned. The flag set documents
//! hold the API keys, as in semaphore.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{DirBuilder, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use sr_config::{ApiKey, FlagSetDocument};
use sr_core::cache::{Clock, ObjectRecord, SetRecord, SnapshotCache};
use sr_core::source::BoxFuture;
use sr_crypto::base64::Encoding;
use sr_crypto::sha256::sha256;
use sr_log::{Logger, Value};
use sr_rt::{Handle, Semaphore};
use sr_sys::{flags, remove_dir_at, remove_file_at};
use sr_time::Timestamp;

use crate::at;
use crate::envelope::{digest, Envelope, ObjectRef};
use crate::steps::{is_temporary, read_small, Held, Owned, Step, StepHook};
use crate::yaml::{self, Node, Tree};

const VERSION_FILE: &str = "VERSION";
const LOCK_FILE: &str = "LOCK";
const SNAPSHOT_FILE: &str = "snapshot.json";
const OBJECTS_DIR: &str = "objects";
const VERSION_CONTENT: &[u8] = b"semaphore-snapshot-state 1\n";
const MAX_SNAPSHOT: u64 = 16 << 20;
const MAX_OBJECT: u64 = 16 << 20;
const MAX_OBJECTS: usize = 100_000;
/// The base64 of the largest snapshot and the entries of the largest number of objects.
const MAX_ENVELOPE: u64 = MAX_SNAPSHOT / 3 * 4 + (100_000 << 11) + (64 << 10);
/// Why a directory is not used (semaphore `Disabled*`).
const UNSAFE: &str = "unsafe";
const TARGET: &str = "semaffore_file::cache";

/// A cache directory. An unusable one is logged once and then ignored: it never stops the relay.
pub struct StateDir {
    handle: Handle,
    dir: PathBuf,
    clock: Arc<dyn Clock + Send + Sync>,
    log: Logger,
    /// Held while the directory is ours.
    owned: Option<Arc<Owned>>,
    refused: bool,
    generation: Generation,
    hook: Option<StepHook>,
    /// One open, restore or save at a time: a step that outlived its caller holds it until it has ended.
    turn: Arc<Semaphore>,
}

impl std::fmt::Debug for StateDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateDir")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

/// The generation that the last save stood for.
#[derive(Clone, Default)]
struct Generation {
    number: u64,
    /// The content checksum of what the generation stands for.
    content: String,
    created: Option<Timestamp>,
}

impl StateDir {
    /// The cache directory at `dir`, its saves dated by `clock`. It is opened, created and locked at the first use.
    #[must_use]
    pub fn new(
        handle: &Handle,
        dir: impl Into<PathBuf>,
        clock: Arc<dyn Clock + Send + Sync>,
    ) -> Self {
        Self {
            handle: handle.clone(),
            dir: dir.into(),
            clock,
            log: Logger::disabled(),
            owned: None,
            refused: false,
            generation: Generation::default(),
            hook: None,
            turn: Arc::new(Semaphore::new(1)),
        }
    }

    /// The same directory that says what it refuses to `log`.
    #[must_use]
    pub fn with_logger(mut self, log: Logger) -> Self {
        self.log = log.at(TARGET);
        self
    }

    /// The same directory that calls `hook` before each step.
    #[doc(hidden)]
    #[must_use]
    pub fn with_step_hook(mut self, hook: Arc<dyn Fn(Step) + Send + Sync>) -> Self {
        self.hook = Some(hook);
        self
    }

    /// The directory that is held, once no step of an earlier call runs; none when it is refused.
    async fn open(&mut self) -> Option<Held> {
        let turn = Arc::clone(&self.turn).acquire_owned().await.ok()?;
        if let Some(owned) = &self.owned {
            let owned = Arc::clone(owned);
            return Some(Held::new(&self.handle, self.hook.clone(), owned, turn));
        }
        if self.refused {
            return None;
        }
        let dir = self.dir.clone();
        let hook = self.hook.clone();
        // the pair is dropped in order when the caller goes: the lock first, then the turn
        let opened = self
            .handle
            .spawn_blocking(move || {
                if let Some(hook) = hook {
                    hook(Step::Open);
                }
                (open_owned(&dir), turn)
            })
            .await;
        let reason = match opened {
            Ok((Ok(owned), turn)) => {
                let owned = Arc::new(owned);
                self.owned = Some(Arc::clone(&owned));
                return Some(Held::new(&self.handle, self.hook.clone(), owned, turn));
            }
            Ok((Err(reason), _)) => reason,
            Err(_) => "error",
        };
        self.log.error(
            "cache directory refused: the relay runs without one",
            &[("reason", Value::from(reason))],
        );
        self.refused = true;
        None
    }

    async fn load(&mut self) -> Vec<Arc<SetRecord>> {
        let Some(held) = self.open().await else {
            return Vec::new();
        };
        match load(held, &self.log).await {
            Ok(Some((records, generation))) => {
                self.generation = generation;
                records
            }
            Ok(None) | Err(_) => Vec::new(),
        }
    }

    /// The reason for the log line when the save fails.
    async fn store(&mut self, held: Held, sets: &[Arc<SetRecord>]) -> io::Result<()> {
        let sets = sets.to_vec();
        let last = self.generation.clone();
        let clock = Arc::clone(&self.clock);
        // hashing and serialising every flag set is work for the CPU
        let (held, sealed) = held
            .step(Step::Encode, move |_| Ok(seal(&sets, last, clock.as_ref())))
            .await?;
        // the generation moves on even when the write fails
        self.generation = sealed.generation;
        // what could not be restored does not replace a copy that can (the bounds of `verify`)
        let over = |len: usize, limit: u64| u64::try_from(len).map_or(true, |len| len > limit);
        if over(sealed.snapshot_len, MAX_SNAPSHOT)
            || sealed.envelope.objects.len() > MAX_OBJECTS
            || sealed.envelope.objects.iter().any(|o| o.size > MAX_OBJECT)
        {
            return Err(ErrorKind::FileTooLarge.into());
        }
        write(held, sealed.envelope, sealed.bodies).await
    }
}

impl SnapshotCache for StateDir {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(self.load())
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Some(held) = self.open().await else {
                return false;
            };
            if let Err(err) = self.store(held, sets).await {
                let reason = match err.kind() {
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => "denied",
                    ErrorKind::DirectoryNotEmpty => "unsafe",
                    ErrorKind::FileTooLarge => "too-large",
                    ErrorKind::StorageFull | ErrorKind::QuotaExceeded => "no-space",
                    _ => "io",
                };
                self.log.warn(
                    "cache directory: save failed, polling goes on",
                    &[("reason", Value::from(reason))],
                );
                return false;
            }
            true
        })
    }
}

/// The saved flag sets of the directory and their generation; none, with the line that says why, when there are none
/// to use.
async fn load(held: Held, log: &Logger) -> io::Result<Option<(Vec<Arc<SetRecord>>, Generation)>> {
    let (held, raw) = held
        .read(PathBuf::from(SNAPSHOT_FILE), MAX_ENVELOPE)
        .await?;
    let raw = match raw {
        Ok(raw) => raw,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => {
            log.warn(
                "cache directory: the saved state is not usable, starting empty",
                &[],
            );
            return Ok(None);
        }
    };
    let (mut held, verified) = held.step(Step::Verify, move |_| Ok(verify(&raw))).await?;
    let Some((envelope, document)) = verified else {
        log.warn(
            "cache directory: the cached copy of the flag data is corrupt, starting empty",
            &[],
        );
        return Ok(None);
    };
    let mut bodies: BTreeMap<String, Arc<[u8]>> = BTreeMap::new();
    let mut discarded = 0_u64;
    for object in &envelope.objects {
        let path = Path::new(OBJECTS_DIR).join(&object.sum);
        let (next, body) = held.read(path, object.size).await?;
        let sum = object.sum.clone();
        let (next, body) = next
            .step(Step::Verify, move |_| {
                Ok(body.ok().filter(|body| sum_of(body) == sum))
            })
            .await?;
        held = next;
        match body {
            Some(body) => {
                bodies.insert(object.sum.clone(), body.into());
            }
            None => discarded = discarded.saturating_add(1),
        }
    }
    if discarded > 0 {
        log.warn(
            "cache directory: objects discarded, they are fetched again",
            &[("count", Value::from(discarded))],
        );
    }
    let generation = Generation {
        number: document.generation,
        content: envelope.etag.trim_matches('"').to_owned(),
        created: document.created,
    };
    // a restored state that lacks an object is not served at all (semaphore `Consumer.Seed`)
    let (_, records) = held
        .step(Step::Verify, move |_| Ok(records(&document, &bodies)))
        .await?;
    let Some(records) = records else {
        log.warn(
            "cache directory: the saved flag sets cannot be built, starting empty",
            &[],
        );
        return Ok(None);
    };
    Ok(Some((records, generation)))
}

/// What a save writes, and the generation it stands for.
struct Sealed {
    envelope: Envelope,
    bodies: BTreeMap<String, Arc<[u8]>>,
    generation: Generation,
    snapshot_len: usize,
}

struct DocObject {
    name: String,
    kind: String,
    connection: String,
    key: String,
    format: String,
    checksum: String,
    size: u64,
    modified: Option<Timestamp>,
}

impl DocObject {
    fn node(&self) -> Node {
        let mut entries = vec![
            ("name", text(&self.name)),
            ("kind", text(&self.kind)),
            ("connection", text(&self.connection)),
            ("key", text(&self.key)),
            ("format", text(&self.format)),
            (
                "checksum",
                Node::Map(vec![
                    ("algorithm", text("sha256")),
                    ("value", text(&self.checksum)),
                ]),
            ),
            ("size", Node::Number(self.size)),
        ];
        if let Some(modified) = self.modified {
            entries.push(("modified", Node::Text(modified.to_string())));
        }
        Node::Map(entries)
    }
}

fn text(value: &str) -> Node {
    Node::Text(value.to_owned())
}

/// The snapshot of `sets` that follows the generation `last`.
fn seal(sets: &[Arc<SetRecord>], last: Generation, clock: &(dyn Clock + Send + Sync)) -> Sealed {
    let mut objects: BTreeMap<String, DocObject> = BTreeMap::new();
    let mut bodies: BTreeMap<String, Arc<[u8]>> = BTreeMap::new();
    for set in sets {
        add_set(set, &mut objects, &mut bodies);
    }
    let mut content = Vec::new();
    for object in objects.values() {
        content.extend_from_slice(object.name.as_bytes());
        content.extend_from_slice(object.checksum.as_bytes());
    }
    let content = sum_of(&content);
    let mut generation = last;
    if content != generation.content {
        generation.number = generation.number.saturating_add(1);
        generation.created = Some(clock.now());
        generation.content = content;
    }
    let mut document = vec![
        ("apiVersion", text("semaphore/v1")),
        ("kind", text("Manifest")),
        ("channel", text("computed")),
        ("generation", Node::Number(generation.number)),
    ];
    if let Some(created) = generation.created {
        document.push(("createdAt", Node::Text(created.to_string())));
    }
    document.push((
        "objects",
        Node::List(objects.values().map(DocObject::node).collect()),
    ));
    let snapshot = yaml::emit(&document);
    let refs: Vec<ObjectRef> = bodies
        .iter()
        .filter_map(|(sum, body)| {
            Some(ObjectRef {
                sum: sum.clone(),
                size: u64::try_from(body.len()).ok()?,
            })
        })
        .collect();
    let etag = format!("\"{}\"", generation.content);
    let snapshot_len = snapshot.len();
    let envelope = Envelope {
        digest: digest(&etag, snapshot.as_bytes(), &refs, &[]),
        etag,
        objects: refs,
        stale: Vec::new(),
        snapshot: Encoding::Standard.encode(snapshot.as_bytes()),
        version: 1,
    };
    Sealed {
        envelope,
        bodies,
        generation,
        snapshot_len,
    }
}

/// Objects first and the snapshot last, so the snapshot on disk never names an object that is not there; what it
/// does not name goes afterwards.
async fn write(
    held: Held,
    envelope: Envelope,
    bodies: BTreeMap<String, Arc<[u8]>>,
) -> io::Result<()> {
    let (held, ()) = held
        .step(Step::Check, |held| {
            inspect(held.dir())
                .map_err(|reason| io::Error::new(ErrorKind::PermissionDenied, reason))
        })
        .await?;
    let (mut held, unmarked) = held
        .step(Step::Check, |held| {
            Ok(at::metadata(held.dir(), Path::new(VERSION_FILE)).is_err())
        })
        .await?;
    if unmarked {
        held = held
            .write_atomic(PathBuf::from(VERSION_FILE), Arc::from(VERSION_CONTENT))
            .await?;
    }
    let (mut held, ()) = held
        .step(Step::Directory, |held| objects_dir(held.dir()))
        .await?;
    for (sum, body) in &bodies {
        let object = Path::new(OBJECTS_DIR).join(sum);
        let (next, found) = held.read(object.clone(), MAX_OBJECT).await?;
        held = next;
        // an object of the right name and content is left as it is
        if found.is_ok_and(|found| found.as_slice() == body.as_ref()) {
            continue;
        }
        let blocked = object.clone();
        let (next, ()) = held
            .step(Step::Directory, move |held| unblock(held.dir(), &blocked))
            .await?;
        held = next.write_atomic(object, Arc::clone(body)).await?;
    }
    let (held, ()) = held
        .step(Step::Directory, |held| {
            sync_dir(held.dir(), Path::new(OBJECTS_DIR))
        })
        .await?;
    let (held, raw) = held
        .step(Step::Encode, move |_| Ok(envelope.to_json()))
        .await?;
    let (held, ()) = held
        .step(Step::Directory, |held| {
            unblock(held.dir(), Path::new(SNAPSHOT_FILE))
        })
        .await?;
    let held = held
        .write_atomic(PathBuf::from(SNAPSHOT_FILE), raw.into())
        .await?;
    let (held, ()) = held
        .step(Step::Directory, |held| sync_dir(held.dir(), Path::new(".")))
        .await?;
    // a failure here costs disk space until the next save, never consistency
    let wanted: BTreeSet<String> = bodies.into_keys().collect();
    let held = sweep(held, OBJECTS_DIR, move |name| {
        is_temporary(name) || (is_sum(name) && !wanted.contains(name))
    })
    .await?;
    sweep(held, ".", is_temporary).await?;
    Ok(())
}

/// The directory of the objects, which has to be a directory of this one.
fn objects_dir(dir: BorrowedFd<'_>) -> io::Result<()> {
    let objects = Path::new(OBJECTS_DIR);
    at::private_dir(dir, objects)?;
    // a link to a directory passes above: one planted since the start would take the writes and the deletions below
    // out of the cache directory
    if !at::metadata(dir, objects)?.is_dir() {
        return Err(io::Error::new(ErrorKind::PermissionDenied, UNSAFE));
    }
    Ok(())
}

/// The files that one step removes.
const SWEPT: usize = 64;

/// Removes the files in `below` whose names are `unwanted`.
async fn sweep(
    held: Held,
    below: &'static str,
    unwanted: impl Fn(&str) -> bool + Send + 'static,
) -> io::Result<Held> {
    let (mut held, mut names) = held
        .step(Step::Sweep, move |held| {
            let mut names = at::names(held.dir(), Path::new(below)).unwrap_or_default();
            names.retain(|name| name.to_str().is_some_and(&unwanted));
            Ok(names)
        })
        .await?;
    while !names.is_empty() {
        let rest = names.split_off(names.len().min(SWEPT));
        let batch = std::mem::replace(&mut names, rest);
        (held, ()) = held
            .step(Step::Sweep, move |held| {
                for name in batch {
                    drop(remove_file_at(held.dir(), &Path::new(below).join(name)));
                }
                Ok(())
            })
            .await?;
    }
    Ok(held)
}

fn sum_of(bytes: &[u8]) -> String {
    sr_core::text::hex(&sha256(bytes))
}

fn short(origin: &str) -> String {
    sr_core::text::hex(sha256(origin.as_bytes()).get(..6).unwrap_or_default())
}

fn is_sum(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The manifest of an envelope.
struct Document {
    generation: u64,
    created: Option<Timestamp>,
    objects: Vec<DocObject>,
}

/// The envelope and its document, when the version, the bounds, the order of the lists and the digest hold.
fn verify(raw: &[u8]) -> Option<(Envelope, Document)> {
    let envelope = Envelope::from_json(raw)?;
    let snapshot = Encoding::Standard.decode(&envelope.snapshot).ok()?;
    let ordered = envelope
        .objects
        .windows(2)
        .all(|pair| matches!(pair, [a, b] if a.sum < b.sum));
    let bounded = envelope
        .objects
        .iter()
        .all(|o| is_sum(&o.sum) && o.size >= 1 && o.size <= MAX_OBJECT);
    if envelope.version != 1
        || envelope.objects.len() > MAX_OBJECTS
        || u64::try_from(snapshot.len()).ok()? > MAX_SNAPSHOT
        || !ordered
        || !bounded
        || digest(
            &envelope.etag,
            &snapshot,
            &envelope.objects,
            &envelope.stale,
        ) != envelope.digest
    {
        return None;
    }
    let document = document(yaml::read(&snapshot)?.root())?;
    Some((envelope, document))
}

fn timestamp(node: Option<Tree<'_>>) -> Option<Option<Timestamp>> {
    match node {
        None => Some(None),
        Some(node) if node.is_null() => Some(None),
        Some(node) => node.text()?.parse().ok().map(Some),
    }
}

fn document(tree: Tree<'_>) -> Option<Document> {
    let [api_version, kind, channel, generation, created, objects] = tree.members([
        "apiVersion",
        "kind",
        "channel",
        "generation",
        "createdAt",
        "objects",
    ])?;
    kind?.text()?;
    if api_version?.text()? != "semaphore/v1" || channel?.text()? != "computed" {
        return None;
    }
    let objects = match objects {
        None => Vec::new(),
        Some(objects) => objects
            .list()?
            .into_iter()
            .map(doc_object)
            .collect::<Option<_>>()?,
    };
    Some(Document {
        generation: generation?.number()?,
        created: timestamp(created)?,
        objects,
    })
}

fn doc_object(tree: Tree<'_>) -> Option<DocObject> {
    let [name, kind, connection, key, format, checksum, size, modified] = tree.members([
        "name",
        "kind",
        "connection",
        "key",
        "format",
        "checksum",
        "size",
        "modified",
    ])?;
    let [algorithm, value] = checksum?.members(["algorithm", "value"])?;
    algorithm?.text()?;
    Some(DocObject {
        name: name?.text()?,
        kind: kind?.text()?,
        connection: connection?.text()?,
        key: key?.text()?,
        format: format?.text()?,
        checksum: value?.text()?,
        size: size?.number()?,
        modified: timestamp(modified)?,
    })
}

/// The flag sets of a document; `None` when an object it names is not there.
fn records(
    document: &Document,
    bodies: &BTreeMap<String, Arc<[u8]>>,
) -> Option<Vec<Arc<SetRecord>>> {
    let named: BTreeMap<&str, &DocObject> = document
        .objects
        .iter()
        .map(|object| (object.name.as_str(), object))
        .collect();
    let mut out = Vec::new();
    for object in &document.objects {
        let body = bodies.get(object.checksum.as_str())?;
        if object.kind != "flagSets" {
            continue;
        }
        let parsed = FlagSetDocument::from_yaml(&sr_core::text::document(body)?).ok()?;
        let [set] = parsed.flag_sets.as_slice() else {
            continue;
        };
        let mut objects = Vec::new();
        for name in set.sources.iter().chain(&set.segment_sources) {
            let file = named.get(name.as_str())?;
            objects.push(ObjectRecord {
                segments: file.kind == "segments",
                connection: file.connection.clone(),
                key: file.key.clone(),
                body: Arc::clone(bodies.get(file.checksum.as_str())?),
                modified: file.modified,
            });
        }
        out.push(Arc::new(SetRecord {
            name: set.name.clone(),
            connection: object.connection.clone(),
            id: object.name.clone(),
            api_keys: set.api_keys.clone(),
            objects,
            modified: object.modified,
        }));
    }
    Some(out)
}

/// The name, kind, connection and key of an object to add.
struct Entry<'a> {
    name: String,
    kind: &'a str,
    connection: &'a str,
    key: &'a str,
    modified: Option<Timestamp>,
}

fn add(
    entry: Entry<'_>,
    body: Arc<[u8]>,
    objects: &mut BTreeMap<String, DocObject>,
    bodies: &mut BTreeMap<String, Arc<[u8]>>,
) {
    let value = sum_of(&body);
    let format = match Path::new(entry.key)
        .extension()
        .and_then(std::ffi::OsStr::to_str)
    {
        Some("json") => "json",
        Some("toml") => "toml",
        Some(_) | None => "yaml",
    };
    objects.insert(
        entry.name.clone(),
        DocObject {
            name: entry.name,
            kind: entry.kind.to_owned(),
            connection: entry.connection.to_owned(),
            key: entry.key.to_owned(),
            format: format.to_owned(),
            size: u64::try_from(body.len()).unwrap_or(u64::MAX),
            checksum: value.clone(),
            modified: entry.modified,
        },
    );
    bodies.insert(value, body);
}

/// Add the objects of one flag set and its flag set document, named as semaphore names them.
fn add_set(
    set: &SetRecord,
    objects: &mut BTreeMap<String, DocObject>,
    bodies: &mut BTreeMap<String, Arc<[u8]>>,
) {
    let (mut sources, mut segment_sources) = (Vec::new(), Vec::new());
    for object in &set.objects {
        let (kind, into) = if object.segments {
            ("segments", &mut segment_sources)
        } else {
            ("flags", &mut sources)
        };
        let origin = format!("{kind}\0{}\0{}", object.connection, object.key);
        let sum = sum_of(&object.body);
        let name = format!("f-{}-{}", short(&origin), sum.get(..8).unwrap_or_default());
        // a file that is named again counts where it is named last: a later file wins on a flag key
        into.retain(|known| *known != name);
        into.push(name.clone());
        let entry = Entry {
            name,
            kind,
            connection: &object.connection,
            key: &object.key,
            modified: object.modified,
        };
        add(entry, Arc::clone(&object.body), objects, bodies);
    }
    // a flag set without a flag file is not a valid document: semaphore would reject the whole snapshot for it
    if sources.is_empty() {
        return;
    }
    let names = |list: Vec<String>| Node::List(list.into_iter().map(Node::Text).collect());
    let mut body = vec![("name", text(&set.name)), ("sources", names(sources))];
    if !segment_sources.is_empty() {
        body.push(("segmentSources", names(segment_sources)));
    }
    if !set.api_keys.is_empty() {
        let keys = set.api_keys.iter().map(ApiKey::expose).map(text).collect();
        body.push(("apiKeys", Node::List(keys)));
    }
    let body = yaml::emit(&[
        ("apiVersion", text("semaphore/v1")),
        ("kind", text("FlagSet")),
        ("flagSets", Node::List(vec![Node::Map(body)])),
    ]);
    let key = format!("flagsets/{}.yaml", set.id.trim_start_matches("s-"));
    let entry = Entry {
        name: set.id.clone(),
        kind: "flagSets",
        connection: &set.connection,
        key: &key,
        modified: set.modified,
    };
    add(entry, body.into_bytes().into(), objects, bodies);
}

/// Create the directory and its missing parents with mode 0700.
fn private_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir)
}

fn open_flags(wanted: u32) -> io::Result<i32> {
    i32::try_from(wanted).map_err(io::Error::other)
}

/// Open a directory that is ours and take its lock; the reason it is refused else. Nothing is written into a
/// directory before it is known to be ours.
fn open_owned(dir: &Path) -> Result<Owned, &'static str> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if !meta.is_dir() || meta.permissions().mode() & 0o002 != 0 {
                return Err(UNSAFE);
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            private_dir(dir).map_err(|_| "error")?;
        }
        Err(_) => return Err(UNSAFE),
    }
    let handle = OpenOptions::new()
        .read(true)
        .custom_flags(open_flags(flags::DIRECTORY | flags::NOFOLLOW).map_err(|_| UNSAFE)?)
        .open(dir)
        .map_err(|_| UNSAFE)?;
    let under = handle.as_fd();
    for name in [VERSION_FILE, LOCK_FILE, SNAPSHOT_FILE, OBJECTS_DIR] {
        if at::metadata(under, Path::new(name)).is_ok_and(|meta| meta.is_symlink()) {
            return Err(UNSAFE);
        }
    }
    inspect(under)?;
    Owned::lock(handle, LOCK_FILE)
        .map_err(|_| UNSAFE)?
        .ok_or("locked")
}

/// A directory is ours with our `VERSION`, or without one when it holds nothing but our lock and temporary files.
fn inspect(dir: BorrowedFd<'_>) -> Result<(), &'static str> {
    match read_small(dir, Path::new(VERSION_FILE), 64) {
        Ok(found) if found == VERSION_CONTENT => Ok(()),
        Ok(_) => Err("foreign-version"),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            for name in at::names(dir, Path::new(".")).map_err(|_| UNSAFE)? {
                if !name
                    .to_str()
                    .is_some_and(|n| n == LOCK_FILE || is_temporary(n))
                {
                    return Err(UNSAFE);
                }
            }
            Ok(())
        }
        Err(_) => Err(UNSAFE),
    }
}

/// Make way for a rename to `path`: an empty directory there is removed, one that holds something stays and fails the
/// save (semaphore `destinationBlocked`). Nothing is ever removed recursively.
fn unblock(dir: BorrowedFd<'_>, path: &Path) -> io::Result<()> {
    if at::metadata(dir, path).is_ok_and(|meta| meta.is_dir()) {
        remove_dir_at(dir, path)?;
    }
    Ok(())
}

fn sync_dir(dir: BorrowedFd<'_>, path: &Path) -> io::Result<()> {
    // a FIFO that took the place of the directory is refused, not waited on
    at::open(dir, path, flags::DIRECTORY | flags::NONBLOCK)?.sync_all()
}
