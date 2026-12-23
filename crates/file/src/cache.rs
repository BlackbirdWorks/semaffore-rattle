//! The cache directory (semaphore `internal/statedir`, layout 1): `VERSION`, `LOCK`, `snapshot.json` (an envelope
//! with the document of the served objects and a digest of all of it) and `objects/<sha256>`. Directories are 0700,
//! files 0600, every file is renamed into place, and nothing that does not verify is returned. The flag set documents
//! hold the API keys, as in semaphore.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use sr_config::{ApiKey, FlagSetDocument};
use sr_core::cache::{Clock, ObjectRecord, SetRecord, SnapshotCache};
use sr_core::source::BoxFuture;
use sr_crypto::base64::Encoding;
use sr_crypto::sha256::sha256;
use sr_log::{Logger, Value};
use sr_rt::Handle;
use sr_sys::{flags, lock_exclusive, open_at, remove_dir_at, remove_file_at, rename_at};
use sr_time::Timestamp;

use crate::at;
use crate::envelope::{digest, Envelope, ObjectRef};
use crate::yaml::{self, Node, Tree};

const VERSION_FILE: &str = "VERSION";
const LOCK_FILE: &str = "LOCK";
const SNAPSHOT_FILE: &str = "snapshot.json";
const OBJECTS_DIR: &str = "objects";
const TMP_PREFIX: &str = ".tmp-";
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
        }
    }

    /// The same directory that says what it refuses to `log`.
    #[must_use]
    pub fn with_logger(mut self, log: Logger) -> Self {
        self.log = log.at(TARGET);
        self
    }

    /// The directory that is held; none when it is refused.
    async fn open(&mut self) -> Option<Arc<Owned>> {
        if let Some(owned) = &self.owned {
            return Some(Arc::clone(owned));
        }
        if self.refused {
            return None;
        }
        let dir = self.dir.clone();
        let opened = self
            .handle
            .spawn_blocking(move || open_owned(&dir))
            .await
            .unwrap_or(Err("error"));
        match opened {
            Ok(owned) => {
                let owned = Arc::new(owned);
                self.owned = Some(Arc::clone(&owned));
                Some(owned)
            }
            Err(reason) => {
                self.log.error(
                    "cache directory refused: the relay runs without one",
                    &[("reason", Value::from(reason))],
                );
                self.refused = true;
                None
            }
        }
    }

    async fn load(&mut self) -> Vec<Arc<SetRecord>> {
        let Some(owned) = self.open().await else {
            return Vec::new();
        };
        let log = self.log.clone();
        let read = self.handle.spawn_blocking(move || load(&owned, &log)).await;
        match read {
            Ok(Some((records, generation))) => {
                self.generation = generation;
                records
            }
            Ok(None) | Err(_) => Vec::new(),
        }
    }

    /// The reason for the log line when the save fails.
    async fn store(&mut self, owned: Arc<Owned>, sets: &[Arc<SetRecord>]) -> io::Result<()> {
        let sets = sets.to_vec();
        let last = self.generation.clone();
        let clock = Arc::clone(&self.clock);
        // hashing and serialising every flag set is work for the CPU, and the writes block
        let (generation, written) = self
            .handle
            .spawn_blocking(move || store(&owned, &sets, last, clock.as_ref()))
            .await
            .map_err(io::Error::other)?;
        self.generation = generation;
        written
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
            let Some(owned) = self.open().await else {
                return false;
            };
            if let Err(err) = self.store(owned, sets).await {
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

/// The saved flag sets of `owned` and their generation; none, with the line that says why, when there are none to use.
fn load(owned: &Owned, log: &Logger) -> Option<(Vec<Arc<SetRecord>>, Generation)> {
    let dir = owned.dir();
    let raw = match read_regular(dir, Path::new(SNAPSHOT_FILE), MAX_ENVELOPE) {
        Ok(raw) => raw,
        Err(err) if err.kind() == ErrorKind::NotFound => return None,
        Err(_) => {
            log.warn(
                "cache directory: the saved state is not usable, starting empty",
                &[],
            );
            return None;
        }
    };
    let Some((envelope, document)) = verify(&raw) else {
        log.warn(
            "cache directory: the cached copy of the flag data is corrupt, starting empty",
            &[],
        );
        return None;
    };
    let mut bodies: BTreeMap<&str, Arc<[u8]>> = BTreeMap::new();
    let mut discarded = 0_u64;
    for object in &envelope.objects {
        let path = Path::new(OBJECTS_DIR).join(&object.sum);
        match read_regular(dir, &path, object.size) {
            Ok(body) if sum_of(&body) == object.sum => {
                bodies.insert(&object.sum, body.into());
            }
            Ok(_) | Err(_) => discarded = discarded.saturating_add(1),
        }
    }
    if discarded > 0 {
        log.warn(
            "cache directory: objects discarded, they are fetched again",
            &[("count", Value::from(discarded))],
        );
    }
    // a restored state that lacks an object is not served at all (semaphore `Consumer.Seed`)
    let Some(records) = records(&document, &bodies) else {
        log.warn(
            "cache directory: the saved flag sets cannot be built, starting empty",
            &[],
        );
        return None;
    };
    let generation = Generation {
        number: document.generation,
        content: envelope.etag.trim_matches('"').to_owned(),
        created: document.created,
    };
    Some((records, generation))
}

/// What a save writes, and the generation it stands for.
struct Sealed {
    envelope: Envelope,
    bodies: BTreeMap<String, Arc<[u8]>>,
    generation: Generation,
    snapshot_len: usize,
}

/// Saves `sets`; the generation moves on even when the write fails.
fn store(
    owned: &Owned,
    sets: &[Arc<SetRecord>],
    last: Generation,
    clock: &(dyn Clock + Send + Sync),
) -> (Generation, io::Result<()>) {
    // a save whose caller went away runs to its end: the next one waits for it
    let _writing = owned.writing.lock().unwrap_or_else(PoisonError::into_inner);
    let sealed = seal(sets, last, clock);
    // what could not be restored does not replace a copy that can (the bounds of `verify`)
    let over = |len: usize, limit: u64| u64::try_from(len).map_or(true, |len| len > limit);
    if over(sealed.snapshot_len, MAX_SNAPSHOT)
        || sealed.envelope.objects.len() > MAX_OBJECTS
        || sealed.envelope.objects.iter().any(|o| o.size > MAX_OBJECT)
    {
        return (sealed.generation, Err(ErrorKind::FileTooLarge.into()));
    }
    let written = write(owned.dir(), &sealed.envelope, &sealed.bodies);
    (sealed.generation, written)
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
fn write(
    dir: BorrowedFd<'_>,
    envelope: &Envelope,
    bodies: &BTreeMap<String, Arc<[u8]>>,
) -> io::Result<()> {
    inspect(dir).map_err(|reason| io::Error::new(ErrorKind::PermissionDenied, reason))?;
    if at::metadata(dir, Path::new(VERSION_FILE)).is_err() {
        write_atomic(dir, Path::new(VERSION_FILE), VERSION_CONTENT)?;
    }
    let objects = Path::new(OBJECTS_DIR);
    at::private_dir(dir, objects)?;
    // a link to a directory passes above: one planted since the start would take the writes and the deletions below
    // out of the cache directory
    if !at::metadata(dir, objects)?.is_dir() {
        return Err(io::Error::new(ErrorKind::PermissionDenied, UNSAFE));
    }
    for (sum, body) in bodies {
        let object = objects.join(sum);
        // an object of the right name and content is left as it is
        if read_regular(dir, &object, MAX_OBJECT)
            .is_ok_and(|found| found.as_slice() == body.as_ref())
        {
            continue;
        }
        unblock(dir, &object)?;
        write_atomic(dir, &object, body)?;
    }
    sync_dir(dir, objects)?;
    let raw = envelope.to_json();
    let snapshot = Path::new(SNAPSHOT_FILE);
    unblock(dir, snapshot)?;
    write_atomic(dir, snapshot, &raw)?;
    sync_dir(dir, Path::new("."))?;
    // a failure here costs disk space until the next save, never consistency
    let wanted: BTreeSet<&str> = bodies.keys().map(String::as_str).collect();
    remove_unnamed(dir, objects, |name| is_sum(name) && !wanted.contains(name));
    remove_unnamed(dir, objects, is_our_tmp);
    remove_unnamed(dir, Path::new("."), is_our_tmp);
    Ok(())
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

fn is_our_tmp(name: &str) -> bool {
    name.strip_prefix(TMP_PREFIX).is_some_and(|rest| {
        rest.len() == 16 && rest.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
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
    let document = document(yaml::read(&snapshot)?)?;
    Some((envelope, document))
}

fn timestamp(node: Option<Tree>) -> Option<Option<Timestamp>> {
    match node {
        None => Some(None),
        Some(node) if node.is_null() => Some(None),
        Some(node) => node.text()?.parse().ok().map(Some),
    }
}

fn document(tree: Tree) -> Option<Document> {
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

fn doc_object(tree: Tree) -> Option<DocObject> {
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
fn records(document: &Document, bodies: &BTreeMap<&str, Arc<[u8]>>) -> Option<Vec<Arc<SetRecord>>> {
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

/// The directory as it was opened. Its files are reached through the open handle and never by the configured path
/// again, so what takes the place of that path later is neither written nor cleared (semaphore `os.Root`).
struct Owned {
    handle: File,
    /// Held while the directory is ours; dropping it releases the lock.
    _lock: File,
    /// One save at a time.
    writing: Mutex<()>,
}

impl Owned {
    fn dir(&self) -> BorrowedFd<'_> {
        self.handle.as_fd()
    }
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
    // read and write, as semaphore: such an open never waits for a FIFO, which holds a lock like a file
    let lock_flags = flags::READ_WRITE | flags::CREATE | flags::NOFOLLOW | flags::NONBLOCK;
    let lock = open_at(under, Path::new(LOCK_FILE), lock_flags, 0o600)
        .map(File::from)
        .map_err(|_| UNSAFE)?;
    // does not wait: a directory that another process holds is refused
    lock_exclusive(lock.as_fd()).map_err(|_| "locked")?;
    Ok(Owned {
        handle,
        _lock: lock,
        writing: Mutex::new(()),
    })
}

/// A directory is ours with our `VERSION`, or without one when it holds nothing but our lock and temporary files.
fn inspect(dir: BorrowedFd<'_>) -> Result<(), &'static str> {
    match read_regular(dir, Path::new(VERSION_FILE), 64) {
        Ok(found) if found == VERSION_CONTENT => Ok(()),
        Ok(_) => Err("foreign-version"),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            for name in at::names(dir, Path::new(".")).map_err(|_| UNSAFE)? {
                if !name
                    .to_str()
                    .is_some_and(|n| n == LOCK_FILE || is_our_tmp(n))
                {
                    return Err(UNSAFE);
                }
            }
            Ok(())
        }
        Err(_) => Err(UNSAFE),
    }
}

/// The content of a regular file of at most `limit` bytes. The open never waits, and what it opened is what is judged.
fn read_regular(dir: BorrowedFd<'_>, path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let file = at::open(dir, path, flags::NOFOLLOW | flags::NONBLOCK)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Err(io::Error::new(ErrorKind::InvalidData, "not a regular file"));
    }
    if meta.len() > limit {
        return Err(ErrorKind::FileTooLarge.into());
    }
    let mut out = Vec::new();
    file.take(limit).read_to_end(&mut out)?;
    Ok(out)
}

/// Make way for a rename to `path`: an empty directory there is removed, one that holds something stays and fails the
/// save (semaphore `destinationBlocked`). Nothing is ever removed recursively.
fn unblock(dir: BorrowedFd<'_>, path: &Path) -> io::Result<()> {
    if at::metadata(dir, path).is_ok_and(|meta| meta.is_dir()) {
        remove_dir_at(dir, path)?;
    }
    Ok(())
}

/// Write a temporary file beside `path`, flush it and rename it over `path`.
fn write_atomic(dir: BorrowedFd<'_>, path: &Path, content: &[u8]) -> io::Result<()> {
    let tmp = temporary(path);
    // there is usually nothing to remove
    drop(remove_file_at(dir, &tmp));
    let written = (|| {
        let new = flags::WRITE_ONLY | flags::CREATE | flags::EXCLUSIVE;
        let mut file = File::from(open_at(dir, &tmp, new, 0o600)?);
        file.write_all(content)?;
        file.sync_all()?;
        rename_at(dir, &tmp, path)
    })();
    if written.is_err() {
        drop(remove_file_at(dir, &tmp));
    }
    written
}

/// The temporary file of `path`, beside it. One writer holds the lock, so the process id and the name make one that is
/// free.
fn temporary(path: &Path) -> PathBuf {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let unique = sum_of(format!("{}/{name}", std::process::id()).as_bytes());
    path.with_file_name(format!(
        "{TMP_PREFIX}{}",
        unique.get(..16).unwrap_or_default()
    ))
}

fn sync_dir(dir: BorrowedFd<'_>, path: &Path) -> io::Result<()> {
    // a FIFO that took the place of the directory is refused, not waited on
    at::open(dir, path, flags::DIRECTORY | flags::NONBLOCK)?.sync_all()
}

fn remove_unnamed(dir: BorrowedFd<'_>, below: &Path, unwanted: impl Fn(&str) -> bool) {
    let Ok(names) = at::names(dir, below) else {
        return;
    };
    for name in names {
        if name.to_str().is_some_and(&unwanted) {
            drop(remove_file_at(dir, &below.join(name)));
        }
    }
}
