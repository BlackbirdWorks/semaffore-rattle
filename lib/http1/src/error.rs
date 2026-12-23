use std::fmt;

/// Why a message was refused. The connection cannot be used again after any of these.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The method is not a token.
    Method,
    /// The request target is not one of the four forms.
    Target,
    /// The version is not HTTP/1.0 or HTTP/1.1.
    Version,
    /// The HTTP/2 connection preface.
    H2Preface,
    /// A CR that does not end a line.
    LineEnding,
    /// The status line of an answer.
    Status,
    /// A header name that is not a token, or a line without a colon; obs-fold too.
    HeaderName,
    /// A control byte in a header value.
    HeaderValue,
    /// More header lines than the limit.
    TooManyHeaders,
    /// The head is longer than the limit.
    HeadTooLarge,
    /// The request target is longer than 65,534 bytes.
    UriTooLong,
    /// A `Content-Length` that is not one number.
    ContentLength,
    /// A `Content-Length` within two of the largest 64-bit number, which hyper reserves.
    ContentLengthTooLarge,
    /// A `Transfer-Encoding` other than one `chunked`.
    TransferEncoding,
    /// A `Transfer-Encoding` on HTTP/1.0.
    TransferEncodingOnHttp10,
    /// An expectation other than `100-continue`.
    Expectation,
    /// Both `Content-Length` and `Transfer-Encoding`.
    AmbiguousFraming,
    /// More than one `Host`.
    DuplicateHost,
    /// A chunk size that is not up to 16 hexadecimal digits.
    ChunkSize,
    /// A line ending missing in chunked framing.
    ChunkFraming,
    /// The chunk extensions of the body are longer than the limit.
    ChunkExtensionsTooLong,
    /// The trailer section is over its byte or line limit.
    TrailersTooLarge,
    /// A malformed trailer line.
    Trailer,
    /// The body is longer than the limit.
    BodyTooLarge,
    /// More interim answers than the limit.
    TooManyInterim,
    /// The stream ended inside a message.
    Incomplete,
}

impl ParseError {
    /// The status a server answers before it closes; `None` when it closes with no answer.
    #[must_use]
    pub const fn status(&self) -> Option<u16> {
        match self {
            Self::Method
            | Self::Target
            | Self::Version
            | Self::LineEnding
            | Self::HeaderName
            | Self::HeaderValue
            | Self::ContentLength
            | Self::AmbiguousFraming
            | Self::DuplicateHost
            | Self::ChunkSize
            | Self::ChunkFraming
            | Self::ChunkExtensionsTooLong
            | Self::TrailersTooLarge
            | Self::Trailer
            | Self::BodyTooLarge
            | Self::TransferEncodingOnHttp10
            | Self::H2Preface => Some(400),
            Self::UriTooLong => Some(414),
            Self::Expectation => Some(417),
            Self::TransferEncoding => Some(501),
            Self::TooManyHeaders | Self::HeadTooLarge | Self::ContentLengthTooLarge => Some(431),
            Self::Status | Self::TooManyInterim | Self::Incomplete => None,
        }
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Method => "invalid method",
            Self::Target => "invalid request target",
            Self::Version => "invalid http version",
            Self::H2Preface => "http/2 preface on an http/1 connection",
            Self::LineEnding => "invalid line ending",
            Self::Status => "invalid status line",
            Self::HeaderName => "invalid header name",
            Self::HeaderValue => "invalid header value",
            Self::TooManyHeaders => "too many headers",
            Self::HeadTooLarge => "message head is too large",
            Self::UriTooLong => "request target is too long",
            Self::ContentLength => "invalid content-length",
            Self::ContentLengthTooLarge => "content-length is too large",
            Self::TransferEncoding => "unsupported transfer-encoding",
            Self::TransferEncodingOnHttp10 => "transfer-encoding on http/1.0",
            Self::Expectation => "unsupported expectation",
            Self::AmbiguousFraming => "both content-length and transfer-encoding",
            Self::DuplicateHost => "more than one host header",
            Self::ChunkSize => "invalid chunk size",
            Self::ChunkFraming => "invalid chunk framing",
            Self::ChunkExtensionsTooLong => "chunk extensions are too long",
            Self::TrailersTooLarge => "trailers are too large",
            Self::Trailer => "invalid trailer",
            Self::BodyTooLarge => "body is too large",
            Self::TooManyInterim => "too many interim responses",
            Self::Incomplete => "the stream ended inside a message",
        })
    }
}

impl std::error::Error for ParseError {}

/// Why a header cannot be kept: it would change the framing of a message written with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderError {
    /// The name is not a token.
    Name,
    /// The value holds a control byte other than a tab.
    Value,
}

impl fmt::Display for HeaderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Name => "invalid header name",
            Self::Value => "invalid header value",
        })
    }
}

impl std::error::Error for HeaderError {}

/// Why a message was not written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteError {
    /// The method is not a token.
    Method,
    /// The request target is empty or holds a space, a control or a non-ASCII byte.
    Target,
    /// The status is not a final status.
    Status,
    /// A header the writer was given cannot be written.
    Header(HeaderError),
    /// `Content-Length` and `Transfer-Encoding` are the writer's to set.
    FramingHeader,
    /// A request has no `Host`.
    MissingHost,
    /// The body is longer or shorter than announced.
    BodyLength,
}

impl fmt::Display for WriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Method => f.write_str("invalid method"),
            Self::Target => f.write_str("invalid request target"),
            Self::Status => f.write_str("not a final status"),
            Self::Header(error) => error.fmt(f),
            Self::FramingHeader => f.write_str("a framing header was given"),
            Self::MissingHost => f.write_str("a request needs a host header"),
            Self::BodyLength => f.write_str("the body does not have the announced length"),
        }
    }
}

impl std::error::Error for WriteError {}

impl From<HeaderError> for WriteError {
    fn from(error: HeaderError) -> Self {
        Self::Header(error)
    }
}
