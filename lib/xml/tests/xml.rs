//! Documents shaped as AWS S3 and STS answer, and what the reader refuses.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects
)]

use sr_crypto::base64::Encoding;
use sr_xml::{Element, ErrorKind, Event, Reader, MAX_ATTRIBUTES, MAX_DEPTH};

const CAP: usize = 64 * 1024;

/// One event per item: `<name a=v>`, `'text'`, `</name>`.
fn events(input: &[u8], cap: usize) -> Result<String, ErrorKind> {
    let mut out = Vec::new();
    for event in Reader::new(input, cap).map_err(|e| e.kind())? {
        out.push(match event.map_err(|e| e.kind())? {
            Event::Start { name, attributes } => {
                let attributes: String = attributes
                    .iter()
                    .map(|a| format!(" {}={}", a.name(), a.value()))
                    .collect();
                format!("<{name}{attributes}>")
            }
            Event::Text(text) => format!("'{text}'"),
            Event::End { name } => format!("</{name}>"),
        });
    }
    Ok(out.join(" "))
}

#[test]
fn documents_are_read_as_events() {
    let rows: &[(&str, &str, &str)] = &[
        ("empty element", "<a></a>", "<a> </a>"),
        ("self-closing", "<a/>", "<a> </a>"),
        (
            "self-closing with space",
            "<a ><b /></a >",
            "<a> <b> </b> </a>",
        ),
        (
            "declaration",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<a/>",
            "<a> </a>",
        ),
        (
            "byte order mark",
            "\u{feff}<?xml version=\"1.0\"?><a/>",
            "<a> </a>",
        ),
        (
            "prefixes are ignored",
            "<s3:a xmlns:s3=\"urn:x\"><s3:b/></s3:a>",
            "<a> <b> </b> </a>",
        ),
        (
            "namespace declarations are dropped",
            "<a xmlns=\"urn:x\" k=\"v\"/>",
            "<a k=v> </a>",
        ),
        (
            "attribute quoting",
            "<a b='1 \"2\"' c = \"3 '4'\"/>",
            "<a b=1 \"2\" c=3 '4'> </a>",
        ),
        (
            "attribute references and blanks",
            "<a b=\"x&amp;&#10;y\tz\r\nw>\"/>",
            "<a b=x&\ny z w>> </a>",
        ),
        (
            "five entities",
            "<a>&amp;&lt;&gt;&quot;&apos;</a>",
            "<a> '&<>\"'' </a>",
        ),
        (
            "decimal and hex references",
            "<a>&#65;&#x42;&#x1F600;&#0067;</a>",
            "<a> 'AB\u{1f600}C' </a>",
        ),
        (
            "cdata",
            "<a><![CDATA[<b>&amp;]]></a>",
            "<a> '<b>&amp;' </a>",
        ),
        (
            "cdata, comment and text are one text",
            "<a>1<!-- c -->2<![CDATA[3]]><?pi x?>4</a>",
            "<a> '1234' </a>",
        ),
        ("empty cdata", "<a><![CDATA[]]></a>", "<a> </a>"),
        ("line ends", "<a>1\r\n2\r3&#13;</a>", "<a> '1\n2\n3\r' </a>"),
        (
            "blanks between elements are dropped",
            "<a>\n  <b>x</b>\n  <c/>\n</a>\n",
            "<a> <b> 'x' </b> <c> </c> </a>",
        ),
        (
            "blanks of a leaf are kept",
            "<a><b>  </b></a>",
            "<a> <b> '  ' </b> </a>",
        ),
        (
            "comments and instructions around the root",
            "<!-- a --><?p?> <a/> <!-- b --><?q r?>\n",
            "<a> </a>",
        ),
        (
            "unicode names and text",
            "<clé>ñ 日本</clé>",
            "<clé> 'ñ 日本' </clé>",
        ),
    ];
    for (name, input, want) in rows {
        assert_eq!(
            events(input.as_bytes(), CAP).as_deref(),
            Ok(*want),
            "{name}"
        );
    }
}

#[test]
fn bad_documents_are_refused() {
    use ErrorKind::{
        DocType, DuplicateAttribute, InvalidChar, InvalidCharRef, InvalidUtf8, Malformed,
        MismatchedTag, MultipleRoots, NoRoot, UnexpectedEof, UnknownEntity,
    };
    let rows: &[(&str, &[u8], ErrorKind)] = &[
        ("empty", b"", NoRoot),
        ("only blanks", b" \n", NoRoot),
        ("only a declaration", b"<?xml version=\"1.0\"?>", NoRoot),
        ("doctype", b"<!DOCTYPE a><a/>", DocType),
        (
            "external entity",
            b"<!DOCTYPE a [<!ENTITY x SYSTEM \"file:///etc/passwd\">]><a>&x;</a>",
            DocType,
        ),
        (
            "billion laughs",
            b"<!DOCTYPE a [<!ENTITY x \"y\"><!ENTITY z \"&x;&x;\">]><a>&z;</a>",
            DocType,
        ),
        (
            "entity declaration inside",
            b"<a><!ENTITY x \"y\"></a>",
            DocType,
        ),
        ("undeclared entity", b"<a>&nbsp;</a>", UnknownEntity),
        ("unterminated reference", b"<a>&amp</a>", Malformed),
        ("bare ampersand in attribute", b"<a b=\"&\"/>", Malformed),
        ("reference to nul", b"<a>&#0;</a>", InvalidCharRef),
        (
            "reference to a surrogate",
            b"<a>&#xD800;</a>",
            InvalidCharRef,
        ),
        (
            "reference past unicode",
            b"<a>&#x110000;</a>",
            InvalidCharRef,
        ),
        (
            "reference overflow",
            b"<a>&#99999999999999999999;</a>",
            InvalidCharRef,
        ),
        ("signed reference", b"<a>&#+65;</a>", InvalidCharRef),
        ("empty reference", b"<a>&#x;</a>", InvalidCharRef),
        ("control character", b"<a>\x01</a>", InvalidChar),
        (
            "control character in cdata",
            b"<a><![CDATA[\x01]]></a>",
            InvalidChar,
        ),
        (
            "control character in comment",
            b"<a><!--\x01--></a>",
            InvalidChar,
        ),
        ("not utf-8", b"<a>\xff</a>", InvalidUtf8),
        ("cut utf-8", b"<a>\xc3", InvalidUtf8),
        ("mismatched", b"<a></b>", MismatchedTag),
        ("mismatched prefix", b"<x:a></y:a>", MismatchedTag),
        ("end without start", b"<a/></a>", MismatchedTag),
        ("leading end tag", b"</a>", MismatchedTag),
        ("unclosed", b"<a><b></b>", UnexpectedEof),
        ("cut in text", b"<a>x", UnexpectedEof),
        ("cut in start tag", b"<a b=\"1\"", UnexpectedEof),
        ("cut in end tag", b"<a></a", UnexpectedEof),
        ("cut in value", b"<a b=\"1", UnexpectedEof),
        ("cut in comment", b"<a/><!-- ", UnexpectedEof),
        ("cut in cdata", b"<a><![CDATA[x", UnexpectedEof),
        ("cut in instruction", b"<a/><?p", UnexpectedEof),
        ("two roots", b"<a/><b/>", MultipleRoots),
        ("text before the root", b"x<a/>", Malformed),
        ("text after the root", b"<a/>x", Malformed),
        ("reference after the root", b"<a/>&#32;", Malformed),
        ("cdata outside the root", b"<a/><![CDATA[ ]]>", Malformed),
        (
            "late declaration",
            b" <?xml version=\"1.0\"?><a/>",
            Malformed,
        ),
        (
            "double hyphen in comment",
            b"<a><!-- a -- b --></a>",
            Malformed,
        ),
        (
            "comment ending in a hyphen",
            b"<a><!-- a ---></a>",
            Malformed,
        ),
        ("cdata end in text", b"<a>]]></a>", Malformed),
        ("no name", b"< a/>", Malformed),
        ("digit first", b"<1a/>", Malformed),
        ("empty local name", b"<a:/>", Malformed),
        ("attribute without value", b"<a b/>", Malformed),
        ("unquoted value", b"<a b=1/>", Malformed),
        (
            "no blank between attributes",
            b"<a b=\"1\"c=\"2\"/>",
            Malformed,
        ),
        ("less-than in value", b"<a b=\"<\"/>", Malformed),
        ("junk in end tag", b"<a></a b>", Malformed),
        ("instruction without target", b"<? x?><a/>", Malformed),
        (
            "duplicate attribute",
            b"<a b=\"1\" b=\"2\"/>",
            DuplicateAttribute,
        ),
    ];
    for (name, input, want) in rows {
        assert_eq!(events(input, CAP), Err(*want), "{name}");
        assert_eq!(
            Element::parse(input, CAP).map_err(|e| e.kind()),
            Err(*want),
            "{name}: tree"
        );
    }
}

#[test]
fn limits_are_exact() {
    let nested = |depth: usize| format!("{}{}", "<a>".repeat(depth), "</a>".repeat(depth));
    let empty_at = |depth: usize| {
        format!(
            "{}<b/>{}",
            "<a>".repeat(depth - 1),
            "</a>".repeat(depth - 1)
        )
    };
    let attributes = |count: usize| {
        let list: String = (0..count).map(|i| format!(" a{i}=\"\"")).collect();
        format!("<a{list}/>")
    };
    let rows: &[(&str, String, usize, Option<ErrorKind>)] = &[
        ("depth at the cap", nested(MAX_DEPTH), CAP, None),
        (
            "depth over the cap",
            nested(MAX_DEPTH + 1),
            CAP,
            Some(ErrorKind::TooDeep),
        ),
        (
            "self-closing over the cap",
            empty_at(MAX_DEPTH + 1),
            CAP,
            Some(ErrorKind::TooDeep),
        ),
        (
            "attributes at the cap",
            attributes(MAX_ATTRIBUTES),
            CAP,
            None,
        ),
        (
            "attributes over the cap",
            attributes(MAX_ATTRIBUTES + 1),
            CAP,
            Some(ErrorKind::TooManyAttributes),
        ),
        ("size at the cap", "<a/>".to_owned(), 4, None),
        (
            "size over the cap",
            "<a/>".to_owned(),
            3,
            Some(ErrorKind::TooLarge),
        ),
    ];
    assert_eq!(MAX_DEPTH, 64);
    for (name, input, cap, want) in rows {
        assert_eq!(events(input.as_bytes(), *cap).err(), *want, "{name}");
    }
}

#[test]
fn no_prefix_or_byte_change_of_a_document_panics() {
    let document =
        "\u{feff}<?xml version=\"1.0\"?><!--c--><a x='&#x41;'>é<![CDATA[x]]><b/>&amp;\r\n</a>";
    let bytes = document.as_bytes();
    for end in 0..bytes.len() {
        let _ = events(&bytes[..end], CAP);
    }
    for at in 0..bytes.len() {
        for byte in [
            b'<', b'>', b'&', b';', b'"', b'/', b'!', b'?', b' ', b'x', 0, 0xC3,
        ] {
            let mut changed = bytes.to_vec();
            changed[at] = byte;
            let _ = events(&changed, CAP);
        }
    }
}

#[test]
fn an_error_tells_where_and_quotes_nothing() {
    let error = Element::parse(b"<a>hidden&nbsp;</a>", CAP).unwrap_err();
    assert_eq!(error.offset(), 9);
    assert_eq!(error.to_string(), "xml: unknown entity at byte 9");
}

#[test]
fn debug_output_hides_content() {
    let input = b"<a k=\"hidden\">hidden<b/></a>";
    let tree = format!("{:?}", Element::parse(input, CAP).unwrap());
    let stream: Vec<_> = Reader::new(input, CAP).unwrap().collect();
    let reader = Reader::new(input, CAP).unwrap();
    for (name, shown) in [
        ("tree", tree),
        ("events", format!("{stream:?}")),
        ("reader", format!("{reader:?}")),
    ] {
        assert!(!shown.contains("hidden"), "{name}: {shown}");
    }
}

/// S3 answers `ListObjectsV2` without blanks and with a default namespace.
fn list(body: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>flags</Name><Prefix></Prefix>{body}</ListBucketResult>"
    )
}

#[derive(Debug, PartialEq)]
struct Page {
    keys: Vec<(String, String)>,
    prefixes: Vec<String>,
    truncated: String,
    token: Option<String>,
    encoding: Option<String>,
}

fn page(document: &str) -> Page {
    let root = Element::parse(document.as_bytes(), CAP).unwrap();
    assert_eq!(root.name(), "ListBucketResult");
    let text = |element: &Element, name: &str| element.child_text(name).unwrap_or("").to_owned();
    Page {
        keys: root
            .children("Contents")
            .map(|c| (text(c, "Key"), text(c, "ETag")))
            .collect(),
        prefixes: root
            .children("CommonPrefixes")
            .map(|c| text(c, "Prefix"))
            .collect(),
        truncated: text(&root, "IsTruncated"),
        token: root.child_text("NextContinuationToken").map(str::to_owned),
        encoding: root.child_text("EncodingType").map(str::to_owned),
    }
}

fn owned(list: &[(&str, &str)]) -> Vec<(String, String)> {
    list.iter()
        .map(|(k, e)| ((*k).to_owned(), (*e).to_owned()))
        .collect()
}

#[test]
fn list_objects_v2_answers() {
    let rows = [
        (
            "empty",
            list("<KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>"),
            Page { keys: vec![], prefixes: vec![], truncated: "false".into(), token: None, encoding: None },
        ),
        (
            "one page with escaped and unicode keys",
            list("<KeyCount>2</KeyCount><IsTruncated>false</IsTruncated>\
                  <Contents><Key>a&amp;b.yaml</Key><LastModified>2026-01-02T03:04:05.000Z</LastModified>\
                  <ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag><Size>0</Size></Contents>\
                  <Contents><Key>équipe/ü &#x1F600;.yaml</Key><ETag>\"9b2cf535f27731c974343645a3985328-2\"</ETag></Contents>"),
            Page {
                keys: owned(&[
                    ("a&b.yaml", "\"d41d8cd98f00b204e9800998ecf8427e\""),
                    ("équipe/ü \u{1f600}.yaml", "\"9b2cf535f27731c974343645a3985328-2\""),
                ]),
                prefixes: vec![],
                truncated: "false".into(),
                token: None,
                encoding: None,
            },
        ),
        (
            "truncated",
            list("<MaxKeys>1</MaxKeys><IsTruncated>true</IsTruncated><Contents><Key> </Key><ETag>&#34;e&#34;</ETag></Contents>\
                  <NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken>"),
            Page {
                keys: owned(&[(" ", "\"e\"")]),
                prefixes: vec![],
                truncated: "true".into(),
                token: Some("1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=".into()),
                encoding: None,
            },
        ),
        (
            "common prefixes",
            list("<Delimiter>/</Delimiter><IsTruncated>false</IsTruncated>\
                  <CommonPrefixes><Prefix>eu/</Prefix></CommonPrefixes><CommonPrefixes><Prefix>us/</Prefix></CommonPrefixes>"),
            Page { keys: vec![], prefixes: vec!["eu/".into(), "us/".into()], truncated: "false".into(), token: None, encoding: None },
        ),
        (
            "url encoding is left to the caller",
            list("<EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>\
                  <Contents><Key>a+b%26c%01.yaml</Key><ETag>&quot;e&quot;</ETag></Contents>"),
            Page {
                keys: owned(&[("a+b%26c%01.yaml", "\"e\"")]),
                prefixes: vec![],
                truncated: "false".into(),
                token: None,
                encoding: Some("url".into()),
            },
        ),
    ];
    for (name, document, want) in rows {
        assert_eq!(page(&document), want, "{name}");
    }
}

fn plain(encoded: &str) -> String {
    String::from_utf8(Encoding::Standard.decode(encoded).unwrap()).unwrap()
}

#[test]
fn sts_answers_give_their_credentials() {
    let id = plain("ZmFrZS1hY2Nlc3Mta2V5LWlk");
    let secret = plain("ZmFrZS1zZWNyZXQtYWNjZXNzLWtleQ==");
    let token = plain("ZmFrZS1zZXNzaW9uLXRva2Vu");
    for action in ["AssumeRole", "AssumeRoleWithWebIdentity"] {
        let document = format!(
            "<{action}Response xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\n  <{action}Result>\n    \
             <Credentials>\n      <AccessKeyId>{id}</AccessKeyId>\n      <SecretAccessKey>{secret}</SecretAccessKey>\n      \
             <SessionToken>{token}</SessionToken>\n      <Expiration>2026-01-02T03:04:05Z</Expiration>\n    </Credentials>\n  \
             </{action}Result>\n  <ResponseMetadata>\n    <RequestId>r-1</RequestId>\n  </ResponseMetadata>\n</{action}Response>\n"
        );
        let root = Element::parse(document.as_bytes(), CAP).unwrap();
        assert_eq!(root.name(), format!("{action}Response"), "{action}");
        let credentials = root
            .child(&format!("{action}Result"))
            .and_then(|r| r.child("Credentials"))
            .unwrap();
        let got = [
            "AccessKeyId",
            "SecretAccessKey",
            "SessionToken",
            "Expiration",
        ]
        .map(|name| credentials.child_text(name));
        let want = [
            Some(id.as_str()),
            Some(secret.as_str()),
            Some(token.as_str()),
            Some("2026-01-02T03:04:05Z"),
        ];
        assert_eq!(got, want, "{action}");
        assert_eq!(credentials.child("Missing"), None, "{action}");
    }
}

#[test]
fn aws_error_bodies() {
    let rows: [(&str, &str, &[&str], &str, &str); 3] = [
        (
            "s3",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>NoSuchBucket</Code>\
             <Message>The specified bucket does not exist</Message><BucketName>b</BucketName></Error>",
            &[],
            "NoSuchBucket",
            "The specified bucket does not exist",
        ),
        (
            "sts",
            "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\n  <Error>\n    <Type>Sender</Type>\n    \
             <Code>AccessDenied</Code>\n    <Message>not &apos;allowed&apos;</Message>\n  </Error>\n</ErrorResponse>",
            &["Error"],
            "AccessDenied",
            "not 'allowed'",
        ),
        ("empty message", "<Error><Code>SlowDown</Code><Message/></Error>", &[], "SlowDown", ""),
    ];
    for (name, document, path, code, message) in rows {
        let root = Element::parse(document.as_bytes(), CAP).unwrap();
        let error = path
            .iter()
            .try_fold(&root, |e, step| e.child(step))
            .unwrap();
        assert_eq!(
            (error.child_text("Code"), error.child_text("Message")),
            (Some(code), Some(message)),
            "{name}"
        );
    }
}

#[test]
fn an_element_gives_its_attributes() {
    let root = Element::parse(b"<p:a x:k=\"1\" j=\"2\"/>", CAP).unwrap();
    assert_eq!(
        (
            root.name(),
            root.attribute("k"),
            root.attribute("j"),
            root.attribute("z")
        ),
        ("a", Some("1"), Some("2"), None)
    );
    assert_eq!(root.attributes().len(), 2);
    assert_eq!(root.text(), "");
}

#[test]
fn every_refusal_has_its_message() {
    let deep = "<a>".repeat(MAX_DEPTH + 1);
    let many: String = (0..=MAX_ATTRIBUTES).map(|i| format!(" a{i}=''")).collect();
    let many = format!("<a{many}/>");
    let rows: [(&[u8], usize, &str); 14] = [
        (b"<a/>", 1, "document too large at byte 1"),
        (b"\xff", CAP, "invalid utf-8 at byte 0"),
        (b"<a>", CAP, "unexpected end of document at byte 3"),
        (b"< a/>", CAP, "malformed document at byte 1"),
        (b"<!DOCTYPE a>", CAP, "declarations are refused at byte 0"),
        (b"<a>&x;</a>", CAP, "unknown entity at byte 3"),
        (b"<a>&#0;</a>", CAP, "invalid character reference at byte 3"),
        (b"<a>\x00</a>", CAP, "invalid character at byte 3"),
        (b"<a></b>", CAP, "mismatched tag at byte 3"),
        (
            deep.as_bytes(),
            CAP,
            "elements nested too deeply at byte 192",
        ),
        (many.as_bytes(), CAP, "too many attributes at byte 441"),
        (b"<a b='' b=''/>", CAP, "duplicate attribute at byte 8"),
        (b"<a/><a/>", CAP, "more than one root element at byte 4"),
        (b"", CAP, "no root element at byte 0"),
    ];
    for (input, cap, want) in rows {
        let got = Element::parse(input, cap).map_err(|e| e.to_string());
        assert_eq!(got, Err(format!("xml: {want}")), "{want}");
    }
}
