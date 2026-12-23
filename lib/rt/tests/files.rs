#![allow(clippy::unwrap_used, clippy::panic)]

use std::io::ErrorKind;

use sr_rt::{block_on, fs, Runtime};

#[test]
fn files_round_trip() {
    let root = std::env::temp_dir().join(format!("sr-rt-files-{}", std::process::id()));
    // A test that panics under Rattle aborts and leaves its directory, and a sandbox gives process ids again.
    let _ = std::fs::remove_dir_all(&root);
    let runtime = Runtime::new(2).unwrap();
    let handle = runtime.handle();
    block_on(async {
        let nested = root.join("a/b");
        fs::create_dir_all(&handle, &nested).await.unwrap();
        let first = nested.join("first");
        let second = nested.join("second");
        fs::write(&handle, &first, b"text".to_vec()).await.unwrap();
        fs::rename(&handle, &first, &second).await.unwrap();
        assert_eq!(fs::read(&handle, &second).await.unwrap(), b"text");
        assert_eq!(fs::metadata(&handle, &second).await.unwrap().len(), 4);
        assert!(fs::symlink_metadata(&handle, &second)
            .await
            .unwrap()
            .is_file());
        fs::remove_file(&handle, &second).await.unwrap();
        let gone = fs::read(&handle, &second).await.unwrap_err();
        assert_eq!(gone.kind(), ErrorKind::NotFound);
    });
    drop(runtime);
    let after = block_on(fs::read(&handle, &root)).unwrap_err();
    assert_eq!(after.kind(), ErrorKind::Other, "no thread is left to read");
    std::fs::remove_dir_all(root).unwrap();
}
