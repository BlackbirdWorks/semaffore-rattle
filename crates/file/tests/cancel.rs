//! A save or a restore whose caller goes away stops at its next step: the saved state that was there stays whole, no
//! temporary file, task or descriptor is left, and the next call does its work.

#![allow(clippy::unwrap_used, clippy::arithmetic_side_effects)]

mod support;

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use sr_core::cache::{set_id, ObjectRecord, SetRecord, SnapshotCache};
use sr_file::{StateDir, Step};
use sr_rt::{race2, Handle, Notify, Race2};
use support::{run, state_dir, TempDir, GUARD};

/// Holds the save or restore at its step number `at`, and counts the steps that start.
struct Gate {
    at: AtomicUsize,
    started: AtomicUsize,
    steps: Mutex<Vec<Step>>,
    reached: Notify,
    open: Sender<()>,
    wait: Mutex<Receiver<()>>,
}

impl Gate {
    fn new() -> Arc<Self> {
        let (open, wait) = channel();
        Arc::new(Self {
            at: AtomicUsize::new(usize::MAX),
            started: AtomicUsize::new(0),
            steps: Mutex::new(Vec::new()),
            reached: Notify::new(),
            open,
            wait: Mutex::new(wait),
        })
    }

    fn step(&self, step: Step) {
        self.steps.lock().unwrap().push(step);
        if self.started.fetch_add(1, Ordering::SeqCst) == self.at.load(Ordering::SeqCst) {
            self.reached.notify_one();
            self.wait.lock().unwrap().recv_timeout(GUARD).unwrap();
        }
    }

    /// Starts counting again, to hold step `at`.
    fn arm(&self, at: usize) {
        self.at.store(at, Ordering::SeqCst);
        self.started.store(0, Ordering::SeqCst);
        self.steps.lock().unwrap().clear();
    }
}

fn gated(handle: &Handle, dir: &Path) -> (StateDir, Arc<Gate>) {
    let gate = Gate::new();
    let held = Arc::clone(&gate);
    let state = state_dir(handle, dir).with_step_hook(Arc::new(move |step| held.step(step)));
    (state, gate)
}

/// A set of `objects` flag files, the first one `size` bytes longer than its name.
fn set(name: &str, objects: usize, size: usize) -> Vec<Arc<SetRecord>> {
    let objects = (0..objects)
        .map(|at| ObjectRecord {
            segments: false,
            connection: "c".to_owned(),
            key: format!("{name}{at}.yaml"),
            body: format!("{name}{at}{}", "x".repeat(size))
                .into_bytes()
                .into(),
            modified: None,
        })
        .collect();
    vec![Arc::new(SetRecord {
        name: name.to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", name))),
        api_keys: Vec::new(),
        objects,
        modified: None,
    })]
}

/// The descriptors of this process that point below `base`.
fn descriptors(base: &Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target.starts_with(base))
        .count()
}

fn temporaries(cache: &Path) -> usize {
    [cache.to_path_buf(), cache.join("objects")]
        .iter()
        .flat_map(|dir| std::fs::read_dir(dir).unwrap())
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().starts_with(".tmp-")
        })
        .count()
}

/// The tasks of dropped futures end on a worker: a bounded wait for that.
async fn settled(handle: &Handle) -> usize {
    let start = Instant::now();
    while handle.alive_tasks() != 0 && start.elapsed() < GUARD {
        sr_rt::yield_now().await;
    }
    handle.alive_tasks()
}

fn names(sets: &[Arc<SetRecord>]) -> Vec<String> {
    sets.iter().map(|set| set.name.clone()).collect()
}

/// More than one chunk, so that a write and a read take several steps.
const SIZE: usize = (1 << 20) + 1;

/// The steps of a save of the "new" set over the "old" one.
async fn steps_of_a_save(handle: &Handle, size: usize) -> Vec<Step> {
    let base = TempDir::new();
    let (mut state, gate) = gated(handle, &base.path().join("cache"));
    assert!(state.save(&set("old", 3, 1)).await);
    gate.arm(usize::MAX);
    assert!(state.save(&set("new", 3, size)).await);
    let steps = gate.steps.lock().unwrap().clone();
    steps
}

/// Saves "old", drops the caller of the save of "new" while step `at` of `steps` is in hand, and looks at what is left.
async fn cancelled_save(handle: &Handle, size: usize, steps: &[Step], at: usize) {
    let commit = steps.iter().rposition(|s| *s == Step::Rename).unwrap();
    let name = format!("{size} bytes, cancelled at step {at} ({:?})", steps.get(at));
    let base = TempDir::new();
    let cache = base.path().join("cache");
    let (mut state, gate) = gated(handle, &cache);
    assert!(state.save(&set("old", 3, 1)).await, "{name}");
    gate.arm(at);
    let next = set("new", 3, size);
    let ended = race2(gate.reached.notified(), state.save(&next)).await;
    assert!(
        matches!(ended, Race2::First(())),
        "{name}: the save ran through"
    );
    gate.open.send(()).unwrap();
    // waits for the step that was running
    gate.at.store(usize::MAX, Ordering::SeqCst);
    let found = state.restore().await;
    let want = if at >= commit { "new" } else { "old" };
    assert_eq!(names(&found), [want], "{name}");
    let ran = gate
        .steps
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.writes())
        .count();
    let allowed = steps.iter().take(at + 1).filter(|s| s.writes()).count();
    assert_eq!(ran, allowed, "{name}: no step ran after the one in hand");
    assert_eq!(temporaries(&cache), 0, "{name}");
    assert_eq!(
        descriptors(base.path()),
        2,
        "{name}: the directory and its lock"
    );
    assert!(state.save(&next).await, "{name}: the next save");
    assert_eq!(names(&state.restore().await), ["new"], "{name}");
    drop(state);
    assert_eq!(settled(handle).await, 0, "{name}");
    assert_eq!(descriptors(base.path()), 0, "{name}");
}

#[test]
fn a_save_whose_caller_goes_stops_and_leaves_the_saved_state_whole() {
    run(|handle| async move {
        let steps = steps_of_a_save(&handle, 1).await;
        assert!(steps.len() > 10, "a save is steps: {steps:?}");
        for at in 0..steps.len() {
            cancelled_save(&handle, 1, &steps, at).await;
        }
    });
}

#[test]
fn a_save_whose_caller_goes_in_the_middle_of_a_file_removes_it() {
    run(|handle| async move {
        let steps = steps_of_a_save(&handle, SIZE).await;
        let written: Vec<usize> = (0..steps.len())
            .filter(|at| steps.get(*at) == Some(&Step::Write))
            .collect();
        // one of the files takes two writes
        let first = written
            .windows(2)
            .find(|pair| matches!(pair, [a, b] if *b == a + 1))
            .and_then(|pair| pair.first().copied())
            .unwrap();
        for at in [first, first + 1] {
            cancelled_save(&handle, SIZE, &steps, at).await;
        }
    });
}

#[test]
fn a_restore_whose_caller_goes_stops_and_leaves_nothing() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        assert!(state_dir(&handle, &cache).save(&set("old", 3, SIZE)).await);
        let (mut state, gate) = gated(&handle, &cache);
        assert_eq!(names(&state.restore().await), ["old"]);
        gate.arm(usize::MAX);
        assert_eq!(names(&state.restore().await), ["old"]);
        let steps = gate.steps.lock().unwrap().clone();
        assert!(steps.len() > 10, "a restore is steps: {steps:?}");
        for (at, step) in steps.iter().enumerate() {
            let name = format!("cancelled at step {at} ({step:?})");
            gate.arm(at);
            let ended = race2(gate.reached.notified(), state.restore()).await;
            assert!(matches!(ended, Race2::First(())), "{name}: it ran through");
            gate.open.send(()).unwrap();
            gate.at.store(usize::MAX, Ordering::SeqCst);
            assert_eq!(names(&state.restore().await), ["old"], "{name}");
            let ran = gate.steps.lock().unwrap().len();
            assert_eq!(ran, at + 1 + steps.len(), "{name}: nothing ran after");
            assert_eq!(settled(&handle).await, 0, "{name}");
            assert_eq!(descriptors(base.path()), 2, "{name}");
        }
    });
}

#[test]
fn a_cancelled_open_does_not_keep_the_lock() {
    run(|handle| async move {
        let base = TempDir::new();
        let cache = base.path().join("cache");
        let (mut state, gate) = gated(&handle, &cache);
        gate.arm(0);
        let ended = race2(gate.reached.notified(), state.save(&[])).await;
        assert!(matches!(ended, Race2::First(())), "the save ran through");
        gate.open.send(()).unwrap();
        assert!(state.save(&[]).await, "the next save");
        assert!(!state.refused());
    });
}
