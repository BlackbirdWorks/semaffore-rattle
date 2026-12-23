//! The connection key `credentials`: who signs the requests of the S3 source, and which blocks are refused.
#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use common::{answer, connection, server, World};
use sr_awscreds::{Context, Environment};
use sr_config::{CredentialsKind, S3Connection, Secret};
use sr_core::source::{Source, SourceError};
use sr_s3::S3Source;

/// `static-id`, `chain-id`, `issued-id`: the access key ids that tell the signers apart.
const STATIC_ID: &str = "c3RhdGljLWlk";
const CHAIN_ID: &str = "Y2hhaW4taWQ=";
const ISSUED_ID: &str = "aXNzdWVkLWlk";
/// `signing-value`, `session-value`, `identity-value`, `external-value`.
const SIGNING: &str = "c2lnbmluZy12YWx1ZQ==";
const SESSION: &str = "c2Vzc2lvbi12YWx1ZQ==";
const IDENTITY: &str = "aWRlbnRpdHktdmFsdWU=";
const EXTERNAL: &str = "ZXh0ZXJuYWwtdmFsdWU=";

const NO_FILE: &str = "no-such-file";
const ROLE: &str = "arn:aws:iam::000000000000:role/reader";
/// Stands for the address of the scripted server in a credentials block and in the environment.
const SCRIPTED: &str = "SCRIPTED";
/// Nothing listens here.
const DEAD: &str = "http://127.0.0.1:1";
/// A region that AWS does not have; the client of the rows has no TLS, so no request for its host leaves.
const NO_REGION: &str = "xx-nowhere-1";

fn decoded(text: &str) -> String {
    String::from_utf8(
        sr_crypto::base64::Encoding::Standard
            .decode(text)
            .expect("base64"),
    )
    .expect("utf-8")
}

/// The environment of the deployment, as far as the connection names it.
fn var(name: &str) -> Option<String> {
    match name {
        "ID" => Some(decoded(STATIC_ID)),
        "SIGNING" => Some(decoded(SIGNING)),
        "SESSION" => Some(decoded(SESSION)),
        "EXTERNAL" => Some(decoded(EXTERNAL)),
        _ => None,
    }
}

/// The environment the default chain sees.
struct Vars(BTreeMap<String, String>);

impl Environment for Vars {
    fn var(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

/// What one request shows of its signer.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    signed_by: Option<String>,
    session: bool,
    form: Vec<String>,
}

/// The signer of a request, and the named parameters of a call of the token service.
fn seen(request: &str) -> Seen {
    let (head, body) = request.split_once("\r\n\r\n").expect("head");
    let head_lower = head.to_ascii_lowercase();
    let signed_by = head
        .split_once("Credential=")
        .and_then(|(_, rest)| rest.split_once('/'))
        .map(|(id, _)| id.to_owned());
    let mut form: Vec<String> = body
        .split('&')
        .filter(|pair| {
            [
                "Action=",
                "ExternalId=",
                "RoleSessionName=",
                "WebIdentityToken=",
            ]
            .iter()
            .any(|name| pair.starts_with(name))
        })
        .map(str::to_owned)
        .collect();
    form.sort();
    Seen {
        signed_by,
        session: head_lower.contains("x-amz-security-token:"),
        form,
    }
}

/// The answer of the token service to `action`, with the credentials it issues.
fn issued(action: &str) -> Vec<u8> {
    let body = format!(
        "<{action}Response xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><{action}Result><Credentials>\
         <AccessKeyId>{}</AccessKeyId><SecretAccessKey>{}</SecretAccessKey><SessionToken>{}</SessionToken>\
         <Expiration>2099-01-01T00:00:00Z</Expiration></Credentials></{action}Result></{action}Response>",
        decoded(ISSUED_ID),
        decoded(SIGNING),
        decoded(SESSION),
    );
    answer(200, "Content-Type: text/xml\r\n", &body)
}

const REFUSAL: &str = "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>";

fn object() -> Vec<u8> {
    answer(200, "ETag: \"e\"\r\n", "{}")
}

struct Row {
    name: &'static str,
    credentials: String,
    environment: Vec<(&'static str, String)>,
    /// A connection with no `endpoint`, in this region, instead of one that names the scripted server.
    region_only: Option<&'static str>,
    answers: Vec<Vec<u8>>,
    read: Result<(), SourceError>,
    want: Vec<Seen>,
}

fn signed(id: &str, session: bool) -> Seen {
    Seen {
        signed_by: Some(decoded(id)),
        session,
        form: Vec::new(),
    }
}

fn call(signed_by: Option<&str>, form: &[String]) -> Seen {
    Seen {
        signed_by: signed_by.map(decoded),
        session: false,
        form: form.to_vec(),
    }
}

fn web_identity_call(session: &str) -> Seen {
    call(
        None,
        &[
            "Action=AssumeRoleWithWebIdentity".to_owned(),
            format!("RoleSessionName={session}"),
            format!("WebIdentityToken={}", decoded(IDENTITY)),
        ],
    )
}

/// The environment that gives the default chain its keys.
fn chain() -> Vec<(&'static str, String)> {
    vec![
        ("AWS_ACCESS_KEY_ID", decoded(CHAIN_ID)),
        ("AWS_SECRET_ACCESS_KEY", decoded(SIGNING)),
    ]
}

/// The rows of the default chain and of a static block.
fn key_rows(token_file: &str) -> Vec<Row> {
    let fixed = "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
        secretAccessKey: {fromEnv: SIGNING}\n";
    let row = |name, credentials: &str, environment, answers, want| Row {
        name,
        credentials: credentials.to_owned(),
        environment,
        region_only: None,
        answers,
        read: Ok(()),
        want,
    };
    vec![
        row(
            "no block is the default chain",
            "",
            chain(),
            vec![object()],
            vec![signed(CHAIN_ID, false)],
        ),
        row(
            "type chain",
            "    credentials: {type: chain}\n",
            chain(),
            vec![object()],
            vec![signed(CHAIN_ID, false)],
        ),
        row(
            "type chain finds a web identity token file, as IRSA sets it",
            "    credentials: {type: chain}\n",
            vec![
                ("AWS_ROLE_ARN", ROLE.to_owned()),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", token_file.to_owned()),
                ("AWS_ROLE_SESSION_NAME", "pod".to_owned()),
                ("AWS_ENDPOINT_URL_STS", SCRIPTED.to_owned()),
            ],
            vec![issued("AssumeRoleWithWebIdentity"), object()],
            vec![web_identity_call("pod"), signed(ISSUED_ID, true)],
        ),
        row(
            "static wins over the environment",
            fixed,
            chain(),
            vec![object()],
            vec![signed(STATIC_ID, false)],
        ),
        row(
            "static with a session token",
            &format!("{fixed}      sessionToken: {{fromEnv: SESSION}}\n"),
            Vec::new(),
            vec![object()],
            vec![signed(STATIC_ID, true)],
        ),
    ]
}

/// The rows of a connection with no `endpoint` while the environment names one: the address is the one of the region.
fn no_endpoint_rows() -> Vec<Row> {
    let row = |name, variable| Row {
        name,
        credentials:
            "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
            secretAccessKey: {fromEnv: SIGNING}\n    retry: {maxAttempts: 1}\n"
                .to_owned(),
        environment: vec![(variable, SCRIPTED.to_owned())],
        region_only: Some(NO_REGION),
        answers: vec![object()],
        // semaffore says `connect` behind a dead proxy; this client has no TLS and builds no `https` request
        read: Err(SourceError::failed("request")),
        want: Vec::new(),
    };
    vec![
        row(
            "no endpoint, AWS_ENDPOINT_URL_S3 is not read",
            "AWS_ENDPOINT_URL_S3",
        ),
        row(
            "no endpoint, AWS_ENDPOINT_URL is not read",
            "AWS_ENDPOINT_URL",
        ),
    ]
}

/// The rows that ask the token service: `stsEndpoint` is the only override of its address.
fn token_service_rows(token_file: &str) -> Vec<Row> {
    let web = |more: &str, file: &str| {
        format!(
            "    credentials:\n      type: webIdentity\n      roleArn: {ROLE}\n      tokenFile: {file}\n      stsEndpoint: {SCRIPTED}\n{more}"
        )
    };
    let row = |name, credentials, answers, read, want| Row {
        name,
        credentials,
        environment: vec![
            ("AWS_ENDPOINT_URL_STS", DEAD.to_owned()),
            ("AWS_ENDPOINT_URL", DEAD.to_owned()),
        ],
        region_only: None,
        answers,
        read,
        want,
    };
    let mut rows = vec![
        row(
            "web identity",
            web("", token_file),
            vec![issued("AssumeRoleWithWebIdentity"), object()],
            Ok(()),
            vec![web_identity_call("semaffore"), signed(ISSUED_ID, true)],
        ),
        row(
            "web identity with a session name",
            web("      sessionName: relay\n", token_file),
            vec![issued("AssumeRoleWithWebIdentity"), object()],
            Ok(()),
            vec![web_identity_call("relay"), signed(ISSUED_ID, true)],
        ),
        row(
            "web identity that the token service refuses",
            web("", token_file),
            vec![answer(403, "Content-Type: text/xml\r\n", REFUSAL)],
            Err(SourceError::failed("connect")),
            vec![web_identity_call("semaffore")],
        ),
        row(
            "web identity whose token file is not there",
            web("", NO_FILE),
            Vec::new(),
            Err(SourceError::failed("connect")),
            Vec::new(),
        ),
        row(
            "an assumed role, with the chain as its source",
            format!(
                "    credentials:\n      type: assumeRole\n      roleArn: {ROLE}\n      \
                 externalId: {{fromEnv: EXTERNAL}}\n      stsEndpoint: {SCRIPTED}\n"
            ),
            vec![issued("AssumeRole"), object()],
            Ok(()),
            vec![
                call(
                    Some(CHAIN_ID),
                    &[
                        "Action=AssumeRole".to_owned(),
                        format!("ExternalId={}", decoded(EXTERNAL)),
                        "RoleSessionName=semaffore".to_owned(),
                    ],
                ),
                signed(ISSUED_ID, true),
            ],
        ),
    ];
    if let Some(assumed) = rows.last_mut() {
        assumed.environment.extend(chain());
    }
    rows
}

/// The context of a row: its environment is the only one the chain sees.
fn context(world: &World, settings: &S3Connection, row: &Row, endpoint: &str) -> Context {
    let mut context = world.context(settings);
    let mut variables: BTreeMap<String, String> = row
        .environment
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.replace(SCRIPTED, endpoint)))
        .collect();
    variables.insert("AWS_EC2_METADATA_DISABLED".to_owned(), "true".to_owned());
    context.env = Arc::new(Vars(variables));
    context
}

#[test]
fn the_credentials_block_decides_who_signs() {
    let file = std::env::temp_dir().join(format!("sr-s3-identity-{}", std::process::id()));
    std::fs::write(&file, decoded(IDENTITY)).expect("token file");
    let token_file = file.to_str().expect("path").to_owned();
    let rows = key_rows(&token_file)
        .into_iter()
        .chain(token_service_rows(&token_file))
        .chain(no_endpoint_rows());
    for row in rows {
        let world = World::new();
        let (endpoint, requests) = server(row.answers.clone());
        let mut settings = connection(&endpoint, &row.credentials.replace(SCRIPTED, &endpoint));
        if let Some(region) = row.region_only {
            settings.endpoint = None;
            region.clone_into(&mut settings.region);
        }
        let context = context(&world, &settings, &row, &endpoint);
        let handle = world.rt.handle();
        let store = world
            .rt
            .block_on(S3Source::connect(
                "store", &settings, &var, &handle, context,
            ))
            .expect(row.name);
        let got = world.rt.block_on(store.read("f.json")).map(drop);
        assert_eq!(got, row.read, "{}", row.name);
        let got: Vec<Seen> = requests.try_iter().map(|r| seen(&r)).collect();
        assert_eq!(got, row.want, "{}", row.name);
        assert_eq!(world.rt.alive_tasks(), 0, "{}", row.name);
    }
    std::fs::remove_file(file).expect("remove");
}

type Change = fn(&mut S3Connection);

fn credentials(connection: &mut S3Connection) -> &mut sr_config::Credentials {
    connection.credentials.as_mut().expect("credentials")
}

fn unset() -> Option<Secret> {
    let settings = connection(
        DEAD,
        "    credentials:\n      type: static\n      accessKeyId: {fromEnv: UNSET}\n      \
         secretAccessKey: {fromEnv: UNSET}\n",
    );
    settings.credentials?.access_key_id
}

/// Changes of a good static block that leave nothing to build.
fn refusals() -> Vec<(&'static str, Change, &'static str)> {
    vec![
        ("no bucket", |c| c.bucket = None, "NoBucket(\"store\")"),
        (
            "an empty bucket",
            |c| c.bucket = Some(String::new()),
            "NoBucket(\"store\")",
        ),
        (
            "a CA bundle",
            |c| c.ca_bundle_file = Some("ca.pem".to_owned()),
            "CaBundle(\"store\")",
        ),
        (
            "another retry mode",
            |c| {
                c.client.insert("retryMode".to_owned(), "legacy".into());
            },
            "RetryMode(\"store\")",
        ),
        (
            "attempts below zero",
            |c| {
                let settings = connection(DEAD, "    retry: {maxAttempts: 2}\n");
                c.retry = settings.retry;
                c.retry.as_mut().expect("retry").max_attempts = Some(-1);
            },
            "Attempts(\"store\")",
        ),
        (
            "static without the key id",
            |c| credentials(c).access_key_id = None,
            "Secret(\"store\")",
        ),
        (
            "static without the secret key",
            |c| credentials(c).secret_access_key = None,
            "Secret(\"store\")",
        ),
        (
            "a key id that cannot be read",
            |c| credentials(c).access_key_id = unset(),
            "SecretUnresolved { connection: \"store\", key: \"accessKeyId\" }",
        ),
        (
            "a secret key that cannot be read",
            |c| credentials(c).secret_access_key = unset(),
            "SecretUnresolved { connection: \"store\", key: \"secretAccessKey\" }",
        ),
        (
            "a session token that cannot be read",
            |c| credentials(c).session_token = unset(),
            "SecretUnresolved { connection: \"store\", key: \"sessionToken\" }",
        ),
        (
            "an external id that cannot be read",
            |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::AssumeRole);
                block.role_arn = Some(ROLE.to_owned());
                block.external_id = unset();
            },
            "SecretUnresolved { connection: \"store\", key: \"externalId\" }",
        ),
        (
            "an assumed role without the role",
            |c| credentials(c).kind = Some(CredentialsKind::AssumeRole),
            "Credentials(\"store\")",
        ),
        (
            "web identity without the role",
            |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::WebIdentity);
                block.token_file = Some(NO_FILE.to_owned());
            },
            "Credentials(\"store\")",
        ),
        (
            "web identity without the token file",
            |c| {
                let block = credentials(c);
                block.kind = Some(CredentialsKind::WebIdentity);
                block.role_arn = Some(ROLE.to_owned());
            },
            "Credentials(\"store\")",
        ),
    ]
}

/// The bootstrap file is refused for most of these; the adapter holds for itself.
#[test]
fn an_unusable_connection_is_refused_when_it_is_built() {
    for (name, change, want) in refusals() {
        let world = World::new();
        let mut settings = connection(
            DEAD,
            "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
             secretAccessKey: {fromEnv: SIGNING}\n",
        );
        change(&mut settings);
        let handle = world.rt.handle();
        let got = world.rt.block_on(S3Source::connect(
            "store",
            &settings,
            &var,
            &handle,
            world.context(&settings),
        ));
        let got = got.map(drop).map_err(|e| format!("{e:?}"));
        assert_eq!(got, Err(want.to_owned()), "{name}");
    }
}

/// The default chain reads the shared profile, which this relay does not: said when the source is built.
#[test]
fn a_profile_that_gives_credentials_is_refused_at_start() {
    let file = std::env::temp_dir().join(format!("sr-s3-profile-{}", std::process::id()));
    std::fs::write(&file, "[default]\ncredential_process = x\n").expect("profile");
    let variables = BTreeMap::from([(
        "AWS_CONFIG_FILE".to_owned(),
        file.to_str().expect("path").to_owned(),
    )]);
    for (name, block, refused) in [
        ("no block", "", true),
        ("the chain", "    credentials: {type: chain}\n", true),
        (
            "an assumed role, whose source is the chain",
            "    credentials:\n      type: assumeRole\n      roleArn: r\n",
            true,
        ),
        (
            "static keys",
            "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ID}\n      \
             secretAccessKey: {fromEnv: SIGNING}\n",
            false,
        ),
    ] {
        let world = World::new();
        let settings = connection(DEAD, block);
        let mut context = world.context(&settings);
        context.env = Arc::new(Vars(variables.clone()));
        let handle = world.rt.handle();
        let got = world
            .rt
            .block_on(S3Source::connect(
                "store", &settings, &var, &handle, context,
            ))
            .map(drop)
            .map_err(|e| e.to_string());
        let want = "S3 connection `store`: the shared profile gives credentials by \
                    `credential_process`, which is not supported";
        assert_eq!(
            got,
            if refused {
                Err(want.to_owned())
            } else {
                Ok(())
            },
            "{name}"
        );
    }
    std::fs::remove_file(file).expect("remove");
}
