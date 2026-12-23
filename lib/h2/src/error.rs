//! Why a connection or a send is refused.

use std::fmt;

use crate::reason::Reason;

/// Why the connection is over. A `GOAWAY` with [`ConnectionError::reason`] has been queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionError {
    /// The peer broke the protocol, header compression included.
    Protocol,
    /// A frame was larger than the limit.
    FrameSize,
    /// A flow control window was broken.
    FlowControl,
    /// Too many streams were reset before their requests were taken (rapid reset).
    TooManyResets,
    /// Too many streams had to be reset or refused by this side.
    TooManyInternalResets,
    /// A header block came in too many frames.
    TooManyContinuations,
    /// Too many empty or tiny data frames.
    TooManyDataFrames,
    /// A header list was far over its limit.
    HeaderListTooLarge,
}

impl ConnectionError {
    /// The code sent in the `GOAWAY`.
    #[must_use]
    pub const fn reason(self) -> Reason {
        match self {
            Self::Protocol => Reason::PROTOCOL_ERROR,
            Self::FrameSize => Reason::FRAME_SIZE_ERROR,
            Self::FlowControl => Reason::FLOW_CONTROL_ERROR,
            Self::TooManyResets
            | Self::TooManyInternalResets
            | Self::TooManyContinuations
            | Self::TooManyDataFrames
            | Self::HeaderListTooLarge => Reason::ENHANCE_YOUR_CALM,
        }
    }

    /// The debug data of the `GOAWAY`, as `h2` words it.
    pub(crate) const fn debug_data(self) -> &'static str {
        match self {
            Self::Protocol | Self::FrameSize | Self::FlowControl => "",
            Self::TooManyResets => "too_many_resets",
            Self::TooManyInternalResets => "too_many_internal_resets",
            Self::TooManyContinuations => "too_many_continuations",
            Self::TooManyDataFrames => "too_many_data_frames",
            Self::HeaderListTooLarge => "header_list_way_too_large",
        }
    }
}

impl fmt::Display for ConnectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Protocol => "http/2 protocol error",
            Self::FrameSize => "http/2 frame too large",
            Self::FlowControl => "http/2 flow control error",
            Self::TooManyResets => "too many reset streams",
            Self::TooManyInternalResets => "too many refused or faulty streams",
            Self::TooManyContinuations => "too many continuation frames",
            Self::TooManyDataFrames => "too many small data frames",
            Self::HeaderListTooLarge => "header list far over its limit",
        })
    }
}

impl std::error::Error for ConnectionError {}

/// Why nothing was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// The stream is finished, reset or was never there.
    Closed,
    /// This part of the response is not the next one.
    State,
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "http/2 stream is closed",
            Self::State => "http/2 response part out of order",
        })
    }
}

impl std::error::Error for SendError {}
