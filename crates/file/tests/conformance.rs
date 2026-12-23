//! The port rows of `semaffore-testhelpers` against the file source.

#![allow(clippy::unwrap_used)]

mod support;

use sr_file::FileSource;
use support::{conformance, run, TempDir};

#[test]
fn the_file_source_passes_the_source_rows() {
    run(|handle| async move {
        let root = TempDir::new();
        for (key, body) in conformance::SOURCE_OBJECTS {
            let path = root.path().join(key);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, body).unwrap();
        }
        conformance::source(&FileSource::new(&handle, root.path())).await;
    });
}
