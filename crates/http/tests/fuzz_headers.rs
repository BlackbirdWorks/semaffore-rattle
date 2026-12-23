//! Property rows of the request headers of the bulk route through the public router (`fuzz_headers.rs` of semaffore,
//! as fixed-seed loops): `If-None-Match`, the date headers and the credential headers, with any bytes a header may
//! carry. Also the date of the config-sync query.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

#[path = "support/rng.rs"]
mod rng;
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use rng::Rng;
use sr_core::state::{FlagSetState, Registry, Snapshot, Status};
use sr_eval::Queries;
use sr_http::configsync::Target;
use sr_http::server::{router, AppState, MainService, Settings};
use sr_http::service::{Response, Service};
use support::{at, request, run, Chunks};

fn relay() -> MainService {
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![FlagSetState::new(
        "open".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::default(),
    )]));
    router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: at(0),
        settings: Arc::new(Settings::default()),
    })
}

async fn bulk(app: &MainService, lines: &[(&str, Vec<u8>)]) -> Response {
    let mut all: Vec<(&str, &[u8])> = vec![("content-type", b"application/json")];
    all.extend(lines.iter().map(|(name, value)| (*name, value.as_slice())));
    let mut body = Chunks::of(br#"{"context":{"targetingKey":"k"}}"#);
    app.call(request("POST", "/ofrep/v1/evaluate/flags", &all, &mut body))
        .await
}

/// Any bytes a header value may hold, and pieces of entity tag syntax.
fn value(rng: &mut Rng) -> Vec<u8> {
    const PIECES: [&str; 9] = [
        "W/",
        "\"",
        ",",
        " ",
        "*",
        "Bearer ",
        "-",
        "32-",
        "Thu, 01 Jan 1970 00:00:00 GMT",
    ];
    let mut out = Vec::new();
    for _ in 0..rng.below(6) {
        if rng.below(2) == 0 {
            out.extend_from_slice(rng.pick(&PIECES).as_bytes());
        } else {
            out.extend(
                rng.bytes(24)
                    .into_iter()
                    .filter(|&b| b == b'\t' || (b >= b' ' && b != 0x7F)),
            );
        }
    }
    out
}

const CONDITIONAL: [&str; 4] = [
    "if-none-match",
    "if-modified-since",
    "if-unmodified-since",
    "date",
];

#[test]
fn any_header_lines_give_an_answer_or_a_refusal() {
    run(|_| async {
        const NAMES: [&str; 8] = [
            "if-none-match",
            "if-modified-since",
            "if-unmodified-since",
            "date",
            "authorization",
            "x-api-key",
            "content-type",
            "origin",
        ];
        let app = relay();
        let mut rng = Rng::new(7);
        for round in 0..2000 {
            let lines: Vec<(&str, Vec<u8>)> = (0..rng.below(5))
                .map(|_| (*rng.pick(&NAMES), value(&mut rng)))
                .collect();
            let status = bulk(&app, &lines).await.status;
            assert!(
                [200, 304, 401].contains(&status),
                "round {round}: {status} for {lines:?}"
            );
        }
    });
}

#[test]
fn a_date_header_changes_nothing() {
    run(|_| async {
        let app = relay();
        let mut rng = Rng::new(8);
        for round in 0..600 {
            let lines: Vec<(&str, Vec<u8>)> = (0..rng.below(4))
                .map(|_| (*rng.pick(&CONDITIONAL[1..]), value(&mut rng)))
                .collect();
            assert_eq!(bulk(&app, &lines).await.status, 200, "round {round}");
        }
    });
}

/// The other items of the list hold neither a quote nor a comma: semaphore reads those as one quoted item.
#[test]
fn the_current_tag_is_not_modified() {
    run(|_| async {
        let app = relay();
        let first = bulk(&app, &[]).await;
        assert_eq!(first.status, 200);
        let tag = first.headers.get("etag").expect("a tag").to_vec();
        let tag = String::from_utf8(tag).unwrap();
        let mut rng = Rng::new(9);
        let plain = |rng: &mut Rng| -> String {
            rng.bytes(16)
                .into_iter()
                .filter(|&b| (b' '..=b'~').contains(&b) && b != b'"' && b != b',')
                .map(char::from)
                .collect()
        };
        for round in 0..300 {
            let weak = if rng.below(2) == 0 { "W/" } else { "" };
            let mut values: Vec<Vec<u8>> = (0..rng.below(3)).map(|_| value(&mut rng)).collect();
            let (before, after) = (plain(&mut rng), plain(&mut rng));
            let place = rng.below(values.len() + 1);
            values.insert(
                place,
                format!("{before}, {weak}{tag} ,{after}").into_bytes(),
            );
            let lines: Vec<(&str, Vec<u8>)> =
                values.into_iter().map(|v| ("if-none-match", v)).collect();
            let answer = bulk(&app, &lines).await;
            assert_eq!(answer.status, 304, "round {round}: {lines:?}");
            assert!(answer.body.is_empty(), "round {round}");
            assert_eq!(answer.headers.get("etag"), Some(tag.as_bytes()));
        }
    });
}

#[test]
fn any_config_date_is_read_or_ignored() {
    let mut rng = Rng::new(10);
    for _ in 0..2000 {
        let date: String = rng.text(40).bytes().map(|b| format!("%{b:02X}")).collect();
        let _ = Target::from_query(&format!("flagConfigLastModified={date}"));
    }
}
