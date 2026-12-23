//! Messages written into a buffer the caller sends.

use crate::error::{HeaderError, WriteError};
use crate::head::Version;
use crate::headers::{is_token, is_value_byte, HeaderMap};

/// Whether the connection carries another message after one with these headers. `closing` is set when this side will
/// close it whatever they say: a server that drains.
#[must_use]
pub fn keep_alive(version: Version, headers: &HeaderMap, closing: bool) -> bool {
    !closing
        && !headers.has_token("connection", "close")
        && (version == Version::Http11 || headers.has_token("connection", "keep-alive"))
}

/// The interim answer to `Expect: 100-continue`.
pub fn write_continue(out: &mut Vec<u8>) {
    out.extend_from_slice(b"HTTP/1.1 100 Continue\r\n\r\n");
}

/// The length of a body that is about to be written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyLength {
    /// Known before the first byte.
    Known(u64),
    /// Not known: the chunked coding, or for an HTTP/1.0 peer the close of the connection.
    Unknown,
}

#[derive(Debug, Clone, Copy)]
enum Coding {
    /// The message has no body; what is given is dropped.
    Discard,
    Length(u64),
    Chunked,
    Close,
    Done,
}

/// Writes the body after a head, in the framing the head announced.
#[derive(Debug)]
pub struct BodyEncoder {
    coding: Coding,
    keep_alive: bool,
}

impl BodyEncoder {
    /// Writes a part of the body.
    ///
    /// # Errors
    /// [`WriteError::BodyLength`] past the announced length; nothing is written.
    pub fn data(&mut self, out: &mut Vec<u8>, data: &[u8]) -> Result<(), WriteError> {
        match &mut self.coding {
            Coding::Discard => {}
            Coding::Close => out.extend_from_slice(data),
            Coding::Length(remaining) => {
                let count = u64::try_from(data.len()).map_err(|_| WriteError::BodyLength)?;
                *remaining = remaining.checked_sub(count).ok_or(WriteError::BodyLength)?;
                out.extend_from_slice(data);
            }
            // an empty chunk would end the body
            Coding::Chunked if data.is_empty() => {}
            Coding::Chunked => {
                out.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
                out.extend_from_slice(data);
                out.extend_from_slice(b"\r\n");
            }
            Coding::Done => return Err(WriteError::BodyLength),
        }
        Ok(())
    }

    /// Ends the body.
    ///
    /// # Errors
    /// [`WriteError::BodyLength`] short of the announced length; the connection has to be closed.
    pub fn finish(&mut self, out: &mut Vec<u8>) -> Result<(), WriteError> {
        match self.coding {
            Coding::Length(remaining) if remaining > 0 => return Err(WriteError::BodyLength),
            Coding::Chunked => out.extend_from_slice(b"0\r\n\r\n"),
            Coding::Discard | Coding::Length(_) | Coding::Close | Coding::Done => {}
        }
        self.coding = Coding::Done;
        Ok(())
    }

    /// Whether the connection carries another message after this one.
    #[must_use]
    pub const fn keep_alive(&self) -> bool {
        self.keep_alive
    }
}

/// One header line, the name in lower case as hyper writes it.
fn line(out: &mut Vec<u8>, name: &str, value: &[u8]) {
    out.extend(name.bytes().map(|byte| byte.to_ascii_lowercase()));
    out.extend_from_slice(b": ");
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

fn check_framing(headers: &HeaderMap) -> Result<(), WriteError> {
    if headers.contains("content-length") || headers.contains("transfer-encoding") {
        return Err(WriteError::FramingHeader);
    }
    Ok(())
}

const fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        412 => "Precondition Failed",
        413 => "Payload Too Large",
        414 => "URI Too Long",
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        _ => "<none>",
    }
}

/// An answer to write.
#[derive(Debug, Clone, Copy)]
pub struct Response<'a> {
    status: u16,
    headers: &'a HeaderMap,
    body: BodyLength,
    version: Version,
    head_request: bool,
    keep_alive: bool,
    date: Option<&'a str>,
    length_at: Option<usize>,
}

impl<'a> Response<'a> {
    /// An answer to an HTTP/1.1 request other than `HEAD` on a connection that stays.
    #[must_use]
    pub const fn new(status: u16, headers: &'a HeaderMap, body: BodyLength) -> Self {
        Self {
            status,
            headers,
            body,
            version: Version::Http11,
            head_request: false,
            keep_alive: true,
            date: None,
            length_at: None,
        }
    }

    /// The version of the request, and whether it was `HEAD`.
    #[must_use]
    pub const fn to_request(mut self, version: Version, head: bool) -> Self {
        self.version = version;
        self.head_request = head;
        self
    }

    /// Whether the request and the server allow another request: see [`keep_alive`].
    #[must_use]
    pub const fn keep_alive(mut self, keep: bool) -> Self {
        self.keep_alive = keep;
        self
    }

    /// The `Date` value, when the headers hold none.
    #[must_use]
    pub const fn date(mut self, date: &'a str) -> Self {
        self.date = Some(date);
        self
    }

    /// Puts the framing line after the first `place` header lines instead of after them all, and names a length of 0 to
    /// `HEAD` too, as a route that sets `content-length` itself does. A caller's own framing header is still refused.
    #[must_use]
    pub const fn length_at(mut self, place: usize) -> Self {
        self.length_at = Some(place);
        self
    }

    /// Writes the head.
    ///
    /// # Errors
    /// [`WriteError`]; nothing is written.
    pub fn write(&self, out: &mut Vec<u8>) -> Result<BodyEncoder, WriteError> {
        if !(200..1000).contains(&self.status) {
            return Err(WriteError::Status);
        }
        check_framing(self.headers)?;
        if self
            .date
            .is_some_and(|date| !date.bytes().all(is_value_byte))
        {
            return Err(WriteError::Header(HeaderError::Value));
        }
        let bodiless = self.status == 204 || self.status == 304;
        let close_delimited = !bodiless
            && !self.head_request
            && self.body == BodyLength::Unknown
            && self.version == Version::Http10;
        let persists =
            self.keep_alive && !close_delimited && !self.headers.has_token("connection", "close");

        let version = match self.version {
            Version::Http10 => "HTTP/1.0",
            Version::Http11 => "HTTP/1.1",
        };
        out.extend_from_slice(
            format!("{version} {} {}\r\n", self.status, reason(self.status)).as_bytes(),
        );
        let mut framed = None;
        for (at, (name, value)) in self.headers.iter().enumerate() {
            if self.length_at == Some(at) {
                framed = Some(self.framing(out, bodiless));
            }
            line(out, name, value);
        }
        // a place past the lines is behind the last of them, ahead of `connection`
        if self.length_at.is_some() && framed.is_none() {
            framed = Some(self.framing(out, bodiless));
        }
        match self.version {
            Version::Http11 if !persists && !self.headers.has_token("connection", "close") => {
                line(out, "connection", b"close");
            }
            Version::Http10 if persists && !self.headers.has_token("connection", "keep-alive") => {
                line(out, "connection", b"keep-alive");
            }
            Version::Http10 | Version::Http11 => {}
        }
        let coding = match framed {
            Some(coding) => coding,
            None => self.framing(out, bodiless),
        };
        if let Some(date) = self.date.filter(|_| !self.headers.contains("date")) {
            line(out, "date", date.as_bytes());
        }
        out.extend_from_slice(b"\r\n");
        Ok(BodyEncoder {
            coding,
            keep_alive: persists,
        })
    }

    /// Writes the framing header of the answer, and says how its body goes.
    fn framing(&self, out: &mut Vec<u8>, bodiless: bool) -> Coding {
        if bodiless {
            return Coding::Discard;
        }
        match self.body {
            BodyLength::Known(length) => {
                // a `HEAD` answer of nothing says nothing of the length
                if length > 0 || !self.head_request || self.length_at.is_some() {
                    line(out, "content-length", length.to_string().as_bytes());
                }
                if self.head_request {
                    Coding::Discard
                } else {
                    Coding::Length(length)
                }
            }
            BodyLength::Unknown if self.head_request => Coding::Discard,
            BodyLength::Unknown if self.version == Version::Http10 => Coding::Close,
            BodyLength::Unknown => {
                line(out, "transfer-encoding", b"chunked");
                Coding::Chunked
            }
        }
    }
}

/// An HTTP/1.1 request to write.
#[derive(Debug, Clone, Copy)]
pub struct Request<'a> {
    method: &'a str,
    target: &'a str,
    headers: &'a HeaderMap,
    body: BodyLength,
}

impl<'a> Request<'a> {
    /// A request; `target` is already escaped.
    #[must_use]
    pub const fn new(
        method: &'a str,
        target: &'a str,
        headers: &'a HeaderMap,
        body: BodyLength,
    ) -> Self {
        Self {
            method,
            target,
            headers,
            body,
        }
    }

    /// Writes the head. The headers must hold `Host`.
    ///
    /// # Errors
    /// [`WriteError`]; nothing is written.
    pub fn write(&self, out: &mut Vec<u8>) -> Result<BodyEncoder, WriteError> {
        if !is_token(self.method.as_bytes()) {
            return Err(WriteError::Method);
        }
        if self.target.is_empty() || !self.target.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(WriteError::Target);
        }
        check_framing(self.headers)?;
        if !self.headers.contains("host") {
            return Err(WriteError::MissingHost);
        }
        out.extend_from_slice(format!("{} {} HTTP/1.1\r\n", self.method, self.target).as_bytes());
        for (name, value) in self.headers.iter() {
            line(out, name, value);
        }
        let coding = match self.body {
            BodyLength::Known(length) => {
                if length > 0 || !matches!(self.method, "GET" | "HEAD") {
                    line(out, "content-length", length.to_string().as_bytes());
                }
                Coding::Length(length)
            }
            BodyLength::Unknown => {
                line(out, "transfer-encoding", b"chunked");
                Coding::Chunked
            }
        };
        out.extend_from_slice(b"\r\n");
        let keep_alive = !self.headers.has_token("connection", "close");
        Ok(BodyEncoder { coding, keep_alive })
    }
}
