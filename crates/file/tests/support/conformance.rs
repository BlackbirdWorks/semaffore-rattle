//! The source rows of `semaffore-testhelpers` (`conformance::source`).
// TODO(sr-testhelpers): move

use sr_core::source::{ObjectInfo, Source, SourceError};

pub const SOURCE_OBJECTS: [(&str, &str); 5] = [
    ("conf/a.yaml", "first"),
    ("conf/b.yaml", "second, longer"),
    ("conf/sub/c.yaml", "third"),
    ("confx.yaml", "fourth"),
    ("other/d.yaml", "fifth"),
];

/// The rows of [`Source`], over [`SOURCE_OBJECTS`].
///
pub async fn source(source: &dyn Source) {
    listings(source).await;
    heads(source).await;
    reads(source).await;
    if source.lists_folders() {
        folders(source).await;
    }
}

/// The keys of an answer; a source may say [`SourceError::NotFound`] for an empty one.
fn keys(found: Result<Vec<ObjectInfo>, SourceError>) -> Result<Vec<String>, SourceError> {
    match found {
        Ok(found) => Ok(found.into_iter().map(|o| o.key).collect()),
        Err(SourceError::NotFound) => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

fn owned(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|key| (*key).to_owned()).collect()
}

async fn listings(source: &dyn Source) {
    let cases: [(&str, &str, &[&str]); 4] = [
        (
            "everything, sorted",
            "",
            &[
                "conf/a.yaml",
                "conf/b.yaml",
                "conf/sub/c.yaml",
                "confx.yaml",
                "other/d.yaml",
            ],
        ),
        (
            "a folder",
            "conf/",
            &["conf/a.yaml", "conf/b.yaml", "conf/sub/c.yaml"],
        ),
        (
            "a plain string prefix",
            "conf",
            &[
                "conf/a.yaml",
                "conf/b.yaml",
                "conf/sub/c.yaml",
                "confx.yaml",
            ],
        ),
        ("nothing below the prefix", "none/", &[]),
    ];
    for (name, prefix, want) in cases {
        let listed = keys(source.list(prefix).await);
        assert_eq!(listed, Ok(owned(want)), "list, {name}");
    }
}

async fn heads(source: &dyn Source) {
    let cases: [(&str, &str, &[&str]); 3] = [
        ("an object", "conf/a.yaml", &["conf/a.yaml"]),
        ("only the start of a key", "conf/a", &[]),
        ("a missing object", "conf/none.yaml", &[]),
    ];
    for (name, key, want) in cases {
        let found = keys(source.head(key).await.0);
        assert_eq!(found, Ok(owned(want)), "head, {name}");
    }
}

async fn reads(source: &dyn Source) {
    for (key, body) in SOURCE_OBJECTS {
        let read = source.read(key).await;
        assert_eq!(
            read.as_ref().map(|o| (o.key.as_str(), o.body.as_slice())),
            Ok((key, body.as_bytes())),
            "read {key}"
        );
        let stamp = read.ok().map(|o| o.version);
        // the loader reads an object again only when the listed stamp changes
        let listed = source.head(key).await.0.unwrap_or_default();
        let listed: Vec<_> = listed.iter().map(|o| (&o.version, o.size)).collect();
        let size = u64::try_from(body.len()).ok();
        assert!(
            matches!(listed.as_slice(), [(version, told)]
                if Some(*version) == stamp.as_ref() && (told.is_none() || *told == size)),
            "stamp and size of {key}: listed {listed:?}, read {stamp:?}"
        );
    }
    assert_eq!(
        source.read("conf/none.yaml").await.map(|o| o.key),
        Err(SourceError::NotFound),
        "read, a missing object"
    );
}

async fn folders(source: &dyn Source) {
    let (mut keys, mut token) = (Vec::new(), None::<String>);
    loop {
        let page = source.list_folder("conf/", token.as_deref()).await;
        assert!(page.is_ok(), "list_folder: {page:?}");
        let page = page.unwrap_or_default();
        keys.extend(page.entries.into_iter().map(|o| o.key));
        token = page.next;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(keys, ["conf/a.yaml", "conf/b.yaml"], "list_folder");
}
