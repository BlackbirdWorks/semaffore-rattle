#![allow(
    clippy::unwrap_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_crypto::base64::Encoding;
use sr_sigv4::{
    canonical_query, encode_path, sign, signing_key, Credentials, Payload, Request, Scope,
    SignError, Signed,
};
use sr_time::Timestamp;

// Made-up credentials, so no scanner takes a test for a leak; the expected signatures come from botocore (from the published hash for the PUT). The
// canonical request hashes of the AWS documentation examples do not depend on the key and are asserted as published.
const ID: &str = "dGVzdC1hY2Nlc3MtaWQ=";
const KEY: &str = "dGVzdC1zZWNyZXQtdmFsdWU=";
const TOKEN: &str = "dG9rK2VuL3dpdGg9Y2hhcnM=";

/// 2013-05-24T00:00:00Z.
const S3_TIME: i64 = 1_369_353_600;
/// 2015-08-30T12:36:00Z.
const IAM_TIME: i64 = 1_440_938_160;

type Headers<'a> = Vec<(&'a str, &'a str)>;

fn plain(encoded: &str) -> String {
    String::from_utf8(Encoding::Standard.decode(encoded).unwrap()).unwrap()
}

fn credentials(token: Option<&str>) -> Credentials {
    Credentials::new(&plain(ID), &plain(KEY), token).unwrap()
}

fn s3(region: &str) -> Scope<'_> {
    Scope {
        region,
        service: "s3",
    }
}

fn at(second: i64) -> Timestamp {
    Timestamp::from_second(second).unwrap()
}

fn get<'a>(
    path: &'a str,
    query: &'a [(&'a str, &'a str)],
    headers: &'a [(&'a str, &'a str)],
) -> Request<'a> {
    Request {
        method: "GET",
        path,
        query,
        headers,
        payload: Payload::Bytes(b""),
    }
}

fn run(scope: &Scope<'_>, request: &Request<'_>) -> Signed {
    sign(&credentials(None), scope, at(S3_TIME), request).unwrap()
}

#[test]
fn iam_list_users_example() {
    let creds = Credentials::new(&plain(ID), &plain(KEY), None).unwrap();
    let headers = [
        (
            "Content-Type",
            "application/x-www-form-urlencoded; charset=utf-8",
        ),
        ("Host", "iam.amazonaws.com"),
    ];
    let request = get(
        "/",
        &[("Version", "2010-05-08"), ("Action", "ListUsers")],
        &headers,
    );
    let scope = Scope {
        region: "us-east-1",
        service: "iam",
    };
    let signed = sign(&creds, &scope, at(IAM_TIME), &request).unwrap();
    let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(
        signed.canonical_request,
        format!("GET\n/\nAction=ListUsers&Version=2010-05-08\ncontent-type:application/x-www-form-urlencoded; charset=utf-8\nhost:iam.amazonaws.com\nx-amz-date:20150830T123600Z\n\ncontent-type;host;x-amz-date\n{empty}")
    );
    assert_eq!(
        signed.string_to_sign,
        "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/iam/aws4_request\nf536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59"
    );
    assert_eq!(
        signed.signature,
        "608f4da286b312d4179c324ccbf83e903422d0a9cba54b18c279bc6ffaf7a703"
    );
    assert_eq!(
        signed.authorization,
        format!("AWS4-HMAC-SHA256 Credential={}/20150830/us-east-1/iam/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature={}", plain(ID), signed.signature)
    );
    assert_eq!(
        signed.headers,
        vec![("x-amz-date", "20150830T123600Z".to_owned())]
    );
    assert_eq!(signed.path, "/");
    assert_eq!(signed.query, "Action=ListUsers&Version=2010-05-08");
    assert_eq!(
        sr_crypto::hex::encode(&signing_key(&creds, &scope, "20150830")),
        "b921643c3153ee784ce077136e90e770a609208aaa4963eeddf551ba080f695d"
    );
}

#[test]
fn s3_documentation_examples() {
    let host = ("host", "examplebucket.s3.amazonaws.com");
    let body = b"Welcome to Amazon S3.";
    let range = [host, ("range", "bytes=0-9")];
    let put = [
        host,
        ("date", "Fri, 24 May 2013 00:00:00 GMT"),
        ("x-amz-storage-class", "REDUCED_REDUNDANCY"),
    ];
    let only = [host];
    let rows: Vec<(&str, Request<'_>, &str, &str)> = vec![
        (
            "get with range",
            get("/test.txt", &[], &range),
            "b5769ff6e9b901ec1ed0c43c93a27fc0be305f56ffde19365242c8eff36ecd64",
            "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972",
        ),
        (
            "put",
            Request {
                method: "PUT",
                path: "/test$file.text",
                query: &[],
                headers: &put,
                payload: Payload::Bytes(body),
            },
            "9f54b82eae27f66d4ef7f3eacca148872d0f6c2278f33f0ef53988e0ea5da6f6",
            "9e0e90d9c76de8fa5b200d8c849cd5b8dc7a3be3951ddb7f6a76b4158342019d",
        ),
        (
            "lifecycle",
            get("/", &[("lifecycle", "")], &only),
            "70f92b05d9c9b5c62be6f766775dc2f4446880f2d3a41bc83aa788e33bbce130",
            "9766c798316ff2757b517bc739a67f6213b4ab36dd5da2f94eaebf79c77395ca",
        ),
        (
            "list",
            get("/", &[("max-keys", "2"), ("prefix", "J")], &only),
            "e4c306175351a790afa6b9be42fa32dfde57564f1d6b84e18ca69938da4f663c",
            "df57d21db20da04d7fa30298dd4488ba3a2b47ca3a489c74750e0f1e7df1b9b7",
        ),
    ];
    for (name, request, signature, hash) in rows {
        let signed = run(&s3("us-east-1"), &request);
        assert!(
            signed.string_to_sign.ends_with(hash),
            "{name}\n{}",
            signed.canonical_request
        );
        assert_eq!(
            signed.signature, signature,
            "{name}\n{}",
            signed.canonical_request
        );
    }
}

// Expected signatures from botocore.
#[test]
fn matches_botocore() {
    let host = [("host", "b.example.com")];
    let extra = [
        ("host", "b.example.com"),
        ("Range", "  bytes=0-9  "),
        ("X-Amz-Meta-Note", "a   b\t c"),
    ];
    let list = [
        ("list-type", "2"),
        ("prefix", "flags/a b+c"),
        ("continuation-token", "1/x+y=="),
        ("max-keys", "1000"),
    ];
    let rows: Vec<(&str, Request<'_>, &str)> = vec![
        (
            "spaces",
            get("/a b/c d.yaml", &[], &host),
            "bcbac5ebcd962107ceb7ebc0440f857f6300f5d5e200746424ad253789201727",
        ),
        (
            "plus",
            get("/a+b.yaml", &[], &host),
            "1557811465a4107d8168f2814b34d67d9d509c9170f997eaea72b628d54c4967",
        ),
        (
            "unicode",
            get("/é/日本.yaml", &[], &host),
            "dc1b4fc8eaef70a4c475a090f6da83deb4269303e9c9a8079ba8ea2c51d6db1a",
        ),
        (
            "percent",
            get("/100%25.yaml", &[], &host),
            "ea18abba2a3dacbe3a9e160fba4a5edba5fef0b2aa041769e4f58504daeb3b5f",
        ),
        (
            "reserved",
            get("/!*'()=&$@,:;[]#?.yaml", &[], &host),
            "7c0acc3b169105b53a0788a7e25977171049b94bf9304ba7ea4a5e90e7acee11",
        ),
        (
            "s3 keeps dot segments",
            get("/a/../b//c/./d", &[], &host),
            "a274823196194c0cfed44259d7f3d68bda595c2da1b2f59bb04057e663913a07",
        ),
        (
            "list",
            get("/", &list, &host),
            "7b6ee85268630e3774a29d7b82fb3f9cfbcaf14491867d0431b6718534dc988b",
        ),
        (
            "header spaces",
            get("/k", &[], &extra),
            "24526521a2e0632c831d42172a4c3a0dacefc6a7dfc4b89fd9cce36557ad7151",
        ),
    ];
    for (name, request, signature) in rows {
        let signed = run(&s3("eu-west-1"), &request);
        assert_eq!(
            signed.signature, signature,
            "{name}\n{}",
            signed.canonical_request
        );
    }
    let token = plain(TOKEN);
    let signed = sign(
        &credentials(Some(&token)),
        &s3("eu-west-1"),
        at(S3_TIME),
        &get("/k", &[], &host),
    )
    .unwrap();
    assert_eq!(
        signed.signature,
        "6528d1fa531c70235544b7a503dda76c85afab67756322168063d05dace9acc3"
    );
    assert!(signed.headers.contains(&("x-amz-security-token", token)));

    let sts = [
        (
            "content-type",
            "application/x-www-form-urlencoded; charset=utf-8",
        ),
        ("host", "sts.eu-west-1.amazonaws.com"),
    ];
    let request = Request {
        method: "POST",
        path: "",
        query: &[],
        headers: &sts,
        payload: Payload::Bytes(b"Action=AssumeRole&Version=2011-06-15"),
    };
    let signed = run(
        &Scope {
            region: "eu-west-1",
            service: "sts",
        },
        &request,
    );
    assert_eq!(
        signed.signature,
        "1d7e78da2356bf597bfd6c60a91ca70265012fe89caca74e91b60d53e8b0e055"
    );

    let other = [("host", "x.example.com")];
    let signed = run(
        &Scope {
            region: "eu-west-1",
            service: "execute-api",
        },
        &get("/a b//c/../d", &[], &other),
    );
    assert_eq!(
        signed.signature,
        "cd991e7aeb2af32d60e2c76cbb7be9e75e50d30747734da74cde3ab0e5f5da07"
    );
    assert_eq!(signed.path, "/a%20b/d");
}

#[test]
fn key_encoding() {
    let rows = [
        ("", "/"),
        ("/", "/"),
        ("/a b", "/a%20b"),
        ("/a+b", "/a%2Bb"),
        ("/a/b//c", "/a/b//c"),
        ("/é", "/%C3%A9"),
        ("/100%", "/100%25"),
        ("/-_.~", "/-_.~"),
        ("/a=b&c", "/a%3Db%26c"),
        ("/\u{0}\n", "/%00%0A"),
    ];
    for (path, expected) in rows {
        assert_eq!(encode_path(path), expected, "{path:?}");
    }
}

#[test]
fn query_is_encoded_then_sorted() {
    let rows: Vec<(&str, Headers<'_>, &str)> = vec![
        ("none", vec![], ""),
        ("by name", vec![("b", "1"), ("a", "2")], "a=2&b=1"),
        ("by value", vec![("a", "b"), ("a", "B")], "a=B&a=b"),
        ("after encoding", vec![("a", "z"), ("a", " ")], "a=%20&a=z"),
        ("slash and space", vec![("p", "a/b c")], "p=a%2Fb%20c"),
        ("no value", vec![("acl", "")], "acl="),
    ];
    for (name, query, expected) in rows {
        assert_eq!(canonical_query(&query), expected, "{name}");
    }
}

#[test]
fn payloads() {
    let headers = [("host", "h")];
    let mut request = get("/", &[], &headers);
    let hash = |signed: &Signed| {
        signed
            .headers
            .iter()
            .find(|(n, _)| *n == "x-amz-content-sha256")
            .map(|(_, v)| v.clone())
    };
    let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(hash(&run(&s3("r"), &request)).as_deref(), Some(empty));
    request.payload = Payload::Unsigned;
    let signed = run(&s3("r"), &request);
    assert_eq!(hash(&signed).as_deref(), Some("UNSIGNED-PAYLOAD"));
    assert!(signed.canonical_request.ends_with("\nUNSIGNED-PAYLOAD"));
    request.payload = Payload::Sha256([0xab; 32]);
    assert_eq!(hash(&run(&s3("r"), &request)), Some("ab".repeat(32)));
}

#[test]
fn repeated_headers_are_joined() {
    let headers = [("host", "h"), ("X-A", "2"), ("x-a", "1")];
    let signed = run(&s3("r"), &get("/", &[], &headers));
    assert!(
        signed.canonical_request.contains("\nx-a:2,1\n"),
        "{}",
        signed.canonical_request
    );
}

#[test]
fn refuses_bad_input() {
    let host = ("host", "h");
    let long = "a".repeat(70_000);
    let header_rows: Vec<(&str, Headers<'_>, SignError)> = vec![
        ("no host", vec![("a", "b")], SignError::MissingHost),
        ("empty name", vec![host, ("", "b")], SignError::HeaderName),
        (
            "colon in name",
            vec![host, ("a:b", "c")],
            SignError::HeaderName,
        ),
        (
            "newline in value",
            vec![host, ("a", "b\r\nx: y")],
            SignError::HeaderValue,
        ),
        (
            "nul in value",
            vec![host, ("a", "\0")],
            SignError::HeaderValue,
        ),
        (
            "authorization given",
            vec![host, ("Authorization", "x")],
            SignError::ReservedHeader,
        ),
        (
            "date given",
            vec![host, ("X-Amz-Date", "x")],
            SignError::ReservedHeader,
        ),
        (
            "token given",
            vec![host, ("x-amz-security-token", "x")],
            SignError::ReservedHeader,
        ),
        (
            "hash given",
            vec![host, ("x-amz-content-sha256", "x")],
            SignError::ReservedHeader,
        ),
        ("too large", vec![host, ("a", &long)], SignError::TooLarge),
        ("too many", vec![host; 2000], SignError::TooLarge),
    ];
    let creds = credentials(None);
    for (name, headers, error) in header_rows {
        let result = sign(&creds, &s3("r"), at(0), &get("/", &[], &headers));
        assert_eq!(result.err(), Some(error), "{name}");
    }
    let headers = [host];
    let mut request = get("k", &[], &headers);
    assert_eq!(
        sign(&creds, &s3("r"), at(0), &request).err(),
        Some(SignError::Path)
    );
    request.path = "/";
    for method in ["", "get", "GE T"] {
        request.method = method;
        assert_eq!(
            sign(&creds, &s3("r"), at(0), &request).err(),
            Some(SignError::Method),
            "{method:?}"
        );
    }
    request.method = "GET";
    for region in ["", "a/b", "a b", "a\n"] {
        assert_eq!(
            sign(&creds, &s3(region), at(0), &request).err(),
            Some(SignError::Scope),
            "{region:?}"
        );
    }
    assert_eq!(
        sign(&creds, &s3("r"), Timestamp::MIN, &request).err(),
        Some(SignError::Time)
    );
    assert_eq!(
        sign(&creds, &s3("r"), Timestamp::MAX, &request).err(),
        Some(SignError::Time)
    );
    let rows = [
        ("", "k", None),
        ("i", "", None),
        ("a/b", "k", None),
        ("a b", "k", None),
        ("i", "k", Some("t\r\n")),
        ("i", "k", Some("")),
    ];
    for (id, key, token) in rows {
        assert_eq!(
            Credentials::new(id, key, token).err(),
            Some(SignError::Credentials),
            "{id:?} {token:?}"
        );
    }
    for error in [
        SignError::Method,
        SignError::Path,
        SignError::HeaderName,
        SignError::HeaderValue,
        SignError::ReservedHeader,
        SignError::MissingHost,
        SignError::Scope,
        SignError::Time,
        SignError::Credentials,
        SignError::TooLarge,
    ] {
        let boxed: Box<dyn std::error::Error> = Box::new(error);
        assert!(!boxed.to_string().is_empty(), "{error:?}");
    }
}

#[test]
fn debug_hides_secrets() {
    let token = plain(TOKEN);
    let creds = credentials(Some(&token));
    let signed = sign(&creds, &s3("r"), at(0), &get("/", &[], &[("host", "h")])).unwrap();
    let shown = format!("{creds:?} {signed:?}");
    for secret in [plain(ID), plain(KEY), token, signed.signature.clone()] {
        assert!(!shown.contains(&secret), "{shown}");
    }
}
