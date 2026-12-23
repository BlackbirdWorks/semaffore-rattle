use sr_httpclient::{Url, UrlError};

#[test]
fn urls_are_taken_apart() {
    for (text, https, host, port, target, authority) in [
        (
            "http://example.com",
            false,
            "example.com",
            80,
            "/",
            "example.com",
        ),
        (
            "HTTPS://Example.COM/",
            true,
            "example.com",
            443,
            "/",
            "example.com",
        ),
        (
            "https://h:8443/a/b?c=d",
            true,
            "h",
            8443,
            "/a/b?c=d",
            "h:8443",
        ),
        ("http://h:443", false, "h", 443, "/", "h:443"),
        ("http://h?q=1", false, "h", 80, "/?q=1", "h"),
        (
            "http://[::1]:9000/x",
            false,
            "::1",
            9000,
            "/x",
            "[::1]:9000",
        ),
        ("http://[fd00::2]", false, "fd00::2", 80, "/", "[fd00::2]"),
        (
            "http://169.254.170.23/v1",
            false,
            "169.254.170.23",
            80,
            "/v1",
            "169.254.170.23",
        ),
    ] {
        let url = Url::parse(text).map(|url| {
            (
                url.is_https(),
                url.host().to_owned(),
                url.port(),
                url.target().to_owned(),
                url.authority(),
            )
        });
        let want = (
            https,
            host.to_owned(),
            port,
            target.to_owned(),
            authority.to_owned(),
        );
        assert_eq!(url, Ok(want), "{text}");
    }
}

#[test]
fn other_urls_are_refused() {
    for (text, want) in [
        ("", UrlError::Scheme),
        ("example.com", UrlError::Scheme),
        ("ftp://h/", UrlError::Scheme),
        ("http://user@h/", UrlError::Userinfo),
        ("http://u:p@h/", UrlError::Userinfo),
        ("http:///x", UrlError::Host),
        ("http://:80/", UrlError::Host),
        ("http://h h/", UrlError::Character),
        ("http://h/\r\n", UrlError::Character),
        ("http://h/#f", UrlError::Character),
        ("http://h\\x/", UrlError::Host),
        ("http://[::1/", UrlError::Host),
        ("http://[h]/", UrlError::Host),
        ("http://[::1]x/", UrlError::Host),
        ("http://::1/", UrlError::Host),
        ("http://h:/", UrlError::Port),
        ("http://h:0/", UrlError::Port),
        ("http://h:65536/", UrlError::Port),
        ("http://h:+1/", UrlError::Port),
    ] {
        assert_eq!(Url::parse(text), Err(want), "{text:?}");
        assert!(!want.to_string().is_empty(), "{text:?}");
    }
}
