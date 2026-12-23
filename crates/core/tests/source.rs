//! The source port: its errors and what it does when an adapter gives only `list` and `read`.
#![allow(clippy::unwrap_used)]

mod support;

use sr_core::source::{
    BoxFuture, FolderPage, Object, ObjectInfo, Source, SourceError, Version, MAX_OBJECT_BYTES,
    MAX_SET_FILE_BYTES,
};
use support::run;

struct Two;

fn info(key: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new("1"),
        size: Some(1),
        modified: None,
    }
}

impl Source for Two {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            Ok([info("a"), info("ab")]
                .into_iter()
                .filter(|o| o.key.starts_with(prefix))
                .collect())
        })
    }

    fn read<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }
}

#[test]
fn the_defaults_of_the_port_come_from_list() {
    run(|_| async {
        assert_eq!(Two.head("a").await, (Ok(vec![info("a")]), false));
        assert_eq!(
            Two.list_paged("a").await,
            (Ok(vec![info("a"), info("ab")]), false)
        );
        assert_eq!(
            Two.list_bounded("ab", 0).await,
            (Ok(vec![info("ab")]), false)
        );
        assert!(!Two.lists_folders());
        let page: Result<FolderPage, SourceError> = Two.list_folder("", None).await;
        assert_eq!(page, Err(SourceError::failed("unsupported")));
        assert_eq!(Two.request_limit(), None);
        Two.forget_listing("a");
        assert_eq!(Two.read("a").await, Err(SourceError::NotFound));
    });
}

#[test]
fn the_errors_say_the_words_of_semaffore() {
    let rows = [
        (SourceError::NotFound, "object not found"),
        (SourceError::BadKey, "object key is not allowed"),
        (SourceError::TooLarge, "the object is over the limit"),
        (SourceError::Empty, "the object is empty"),
        (SourceError::RootUnavailable, "root directory unavailable"),
        (SourceError::Denied, "the store refuses the object (denied)"),
        (
            SourceError::Throttled,
            "source failed: request rate limit reached",
        ),
        (SourceError::failed("timeout"), "source failed: timeout"),
    ];
    for (error, want) in rows {
        assert_eq!(error.to_string(), want);
    }
    assert_eq!(Version::new("e1").as_str(), "e1");
    assert_eq!(
        (MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES),
        (16_777_216, 1_048_576)
    );
}
