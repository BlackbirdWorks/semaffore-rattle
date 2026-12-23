//! The decoder of the saved state: whatever the directory holds, a restore returns and never panics, and what was
//! saved reads back as it was.

#![allow(
    clippy::unwrap_used,
    clippy::arithmetic_side_effects,
    clippy::indexing_slicing
)]

mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use sr_core::cache::{set_id, ObjectRecord, SetRecord, SnapshotCache};
use sr_crypto::base64::Encoding;
use sr_crypto::sha256::sha256;
use support::{run, state_dir, TempDir};

/// splitmix64 with a fixed seed: the same rows in every run.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % u64::try_from(bound).unwrap()) as usize
    }

    fn bytes(&mut self, least: usize, bound: usize) -> Vec<u8> {
        let length = least + self.below(bound - least);
        (0..length).map(|_| self.next() as u8).collect()
    }

    /// Text that has no control character, as the `\\PC` of a property.
    fn text(&mut self, bound: usize) -> String {
        const ALPHABET: &[char] = &[
            'a',
            'Z',
            '0',
            ' ',
            ':',
            '-',
            '#',
            '[',
            ']',
            '{',
            '}',
            '&',
            '*',
            '!',
            '|',
            '>',
            '\'',
            '"',
            '%',
            '@',
            '`',
            ',',
            '?',
            '~',
            '.',
            '\\',
            '\u{e9}',
            '\u{1f600}',
        ];
        let length = self.below(bound);
        (0..length)
            .map(|_| ALPHABET[self.below(ALPHABET.len())])
            .collect()
    }
}

/// A `snapshot.json` whose digest holds for `document`, so the document decoder is reached.
fn sealed(document: &[u8]) -> Vec<u8> {
    let mut hashed = Vec::new();
    for part in [&b"\"e\""[..], document, b"stale"] {
        hashed.extend_from_slice(format!("{}:", part.len()).as_bytes());
        hashed.extend_from_slice(part);
    }
    let digest = sr_core::text::hex(&sha256(&hashed));
    format!(
        "{{\"etag\":\"\\\"e\\\"\",\"digest\":\"{digest}\",\"objects\":[],\"snapshot\":\"{}\",\"version\":1}}",
        Encoding::Standard.encode(document)
    )
    .into_bytes()
}

/// Bytes of a `snapshot.json`: anything, or a sealed envelope around anything or around a document with a header.
fn saved_file(seeded: &mut Seeded) -> Vec<u8> {
    let header = "apiVersion: semaphore/v1\nchannel: computed\nkind: Manifest\ngeneration: ";
    match seeded.below(3) {
        0 => seeded.bytes(0, 512),
        1 => sealed(&seeded.bytes(0, 512)),
        _ => {
            let generation = seeded.next();
            let rest = seeded.text(200);
            sealed(format!("{header}{generation}\n{rest}").as_bytes())
        }
    }
}

#[test]
fn a_restore_of_any_bytes_returns() {
    run(|handle| async move {
        let dir = TempDir::new();
        let cache = dir.path().join("cache");
        assert!(state_dir(&handle, &cache).save(&[]).await);
        let mut seeded = Seeded(1);
        for case in 0..256 {
            std::fs::write(cache.join("snapshot.json"), saved_file(&mut seeded)).unwrap();
            let restored = state_dir(&handle, &cache).restore().await;
            assert!(restored.is_empty(), "case {case}");
        }
    });
}

/// A flag set with the flag files `flags` and the segments files `segments`.
fn record(name: &str, flags: &[Vec<u8>], segments: &[Vec<u8>]) -> Arc<SetRecord> {
    let object = |segments: bool, (at, body): (usize, &Vec<u8>)| ObjectRecord {
        segments,
        connection: "c".to_owned(),
        key: format!("{name}/{segments}-{at}.yaml"),
        body: Arc::from(body.as_slice()),
        modified: None,
    };
    let flags = flags.iter().enumerate().map(|o| object(false, o));
    let segments = segments.iter().enumerate().map(|o| object(true, o));
    let file = format!("sets/{name}.yaml");
    Arc::new(SetRecord {
        name: name.to_owned(),
        connection: "c".to_owned(),
        id: set_id(Some(("c", &file))),
        api_keys: Vec::new(),
        objects: flags.chain(segments).collect(),
        modified: None,
    })
}

#[test]
fn what_was_saved_reads_back_equal() {
    run(|handle| async move {
        let mut seeded = Seeded(2);
        for case in 0..32 {
            let mut sets = BTreeMap::new();
            for _ in 0..seeded.below(4) {
                let name: String = (0..=seeded.below(8))
                    .map(|_| char::from(b'a' + seeded.below(26) as u8))
                    .collect();
                let mut files = |least: usize| -> Vec<Vec<u8>> {
                    (0..least + seeded.below(4 - least))
                        .map(|_| seeded.bytes(1, 64))
                        .collect()
                };
                let flags = files(1);
                sets.insert(name, (flags, files(0)));
            }
            let dir = TempDir::new();
            let mut saved: Vec<Arc<SetRecord>> = sets
                .iter()
                .map(|(name, (flags, segments))| record(name, flags, segments))
                .collect();
            let cache = dir.path().join("cache");
            assert!(state_dir(&handle, &cache).save(&saved).await, "case {case}");
            let mut restored = state_dir(&handle, &cache).restore().await;
            saved.sort_by(|a, b| a.id.cmp(&b.id));
            restored.sort_by(|a, b| a.id.cmp(&b.id));
            assert_eq!(restored, saved, "case {case}");
        }
    });
}
