use crate::cluster::SLOTS;

/// Where `MOVED` or `ASK` sends a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Redirect {
    /// The hash slot.
    pub slot: u16,
    /// The host without brackets; empty means the host that answered.
    pub host: String,
    /// The port.
    pub port: u16,
}

/// The class of a server error, by its first word.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorKind {
    /// `READONLY`: a write sent to a replica.
    ReadOnly,
    /// `MOVED`: the slot lives elsewhere for good.
    Moved(Redirect),
    /// `ASK`: ask the other node once, after `ASKING`.
    Ask(Redirect),
    /// `NOPERM`.
    NoPerm,
    /// `NOAUTH`.
    NoAuth,
    /// `WRONGPASS`.
    WrongPass,
    /// `WRONGTYPE`.
    WrongType,
    /// `LOADING`.
    Loading,
    /// `CLUSTERDOWN`.
    ClusterDown,
    /// `TRYAGAIN`.
    TryAgain,
    /// `EXECABORT`.
    ExecAbort,
    /// `BUSY`.
    Busy,
    /// `NOTBUSY`.
    NotBusy,
    /// `MASTERDOWN`.
    MasterDown,
    /// `NOSCRIPT`.
    NoScript,
    /// `CROSSSLOT`.
    CrossSlot,
    /// `OOM`.
    OutOfMemory,
    /// `ERR`.
    Generic,
    /// Any other word, no code word, or a redirect that does not parse.
    Other,
}

/// An error reply of the server.
///
/// `Debug` and `Display` leave the message out: it can quote a user name or an argument.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerError {
    kind: ErrorKind,
    message: String,
}

impl ServerError {
    /// Classifies the text of an error reply.
    #[must_use]
    pub fn parse(text: &[u8]) -> Self {
        let message = String::from_utf8_lossy(text).into_owned();
        let kind = match code_word(&message) {
            Some("READONLY") => ErrorKind::ReadOnly,
            Some("MOVED") => redirect(&message).map_or(ErrorKind::Other, ErrorKind::Moved),
            Some("ASK") => redirect(&message).map_or(ErrorKind::Other, ErrorKind::Ask),
            Some("NOPERM") => ErrorKind::NoPerm,
            Some("NOAUTH") => ErrorKind::NoAuth,
            Some("WRONGPASS") => ErrorKind::WrongPass,
            Some("WRONGTYPE") => ErrorKind::WrongType,
            Some("LOADING") => ErrorKind::Loading,
            Some("CLUSTERDOWN") => ErrorKind::ClusterDown,
            Some("TRYAGAIN") => ErrorKind::TryAgain,
            Some("EXECABORT") => ErrorKind::ExecAbort,
            Some("BUSY") => ErrorKind::Busy,
            Some("NOTBUSY") => ErrorKind::NotBusy,
            Some("MASTERDOWN") => ErrorKind::MasterDown,
            Some("NOSCRIPT") => ErrorKind::NoScript,
            Some("CROSSSLOT") => ErrorKind::CrossSlot,
            Some("OOM") => ErrorKind::OutOfMemory,
            Some("ERR") => ErrorKind::Generic,
            _ => ErrorKind::Other,
        };
        Self { kind, message }
    }

    /// The class.
    #[must_use]
    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    /// The whole text. Do not log it: it can quote a user name or an argument.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The first word, when it is a code word (`[A-Z][A-Z0-9_]{0,31}`).
    #[must_use]
    pub fn code(&self) -> Option<&str> {
        code_word(&self.message)
    }

    /// `READONLY`, also as the quoted reason of another error.
    #[must_use]
    pub fn is_read_only(&self) -> bool {
        self.message.contains("READONLY") || self.message.contains("ReadOnly:")
    }

    /// Was the login refused or missing?
    #[must_use]
    pub fn is_auth_failure(&self) -> bool {
        matches!(self.kind, ErrorKind::NoAuth | ErrorKind::WrongPass)
            || self.message.contains("invalid username-password")
    }

    /// Does it say that the user may not run a command, or that the server does not know it?
    #[must_use]
    pub fn is_denied(&self) -> bool {
        self.message.contains("NOPERM")
            || self.message.contains("unknown command")
            || self.message.contains("unknown subcommand")
    }

    /// Does it refuse `MULTI` or `EXEC` themselves?
    #[must_use]
    pub fn is_transaction_denied(&self) -> bool {
        if !self.is_denied() {
            return false;
        }
        if let Some(name) = self.named_command() {
            return name == "multi" || name == "exec";
        }
        let lower = self.message.to_ascii_lowercase();
        lower.contains("unknown command 'multi'") || lower.contains("unknown command 'exec'")
    }

    /// The command the text names (`'set' command`), in lower case.
    #[must_use]
    pub fn named_command(&self) -> Option<String> {
        if let Some((_, after)) = self.message.rsplit_once("to run the '") {
            let (name, rest) = after.split_once('\'')?;
            return rest
                .starts_with(" command")
                .then(|| name.to_ascii_lowercase());
        }
        let (before, _) = self.message.split_once("' command")?;
        let (_, name) = before.rsplit_once('\'')?;
        Some(name.to_ascii_lowercase())
    }
}

impl std::fmt::Debug for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerError")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.code() {
            Some(code) => write!(f, "the server answered with an {code} error"),
            None => f.write_str("the server answered with an error"),
        }
    }
}

impl std::error::Error for ServerError {}

fn code_word(message: &str) -> Option<&str> {
    let word = message.split([':', ' ']).next()?;
    let valid = word.len() <= 32
        && word.starts_with(|c: char| c.is_ascii_uppercase())
        && word
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    valid.then_some(word)
}

/// `MOVED <slot> <host>:<port>`.
fn redirect(message: &str) -> Option<Redirect> {
    let mut words = message.split(' ').skip(1);
    let slot: u16 = words.next()?.parse().ok()?;
    let address = words.next()?;
    if words.next().is_some() || slot >= SLOTS {
        return None;
    }
    let (host, port) = address.rsplit_once(':')?;
    let host = match host.strip_prefix('[') {
        Some(inner) => inner.strip_suffix(']')?,
        None => host,
    };
    if host.contains(['[', ']']) {
        return None;
    }
    Some(Redirect {
        slot,
        host: host.to_owned(),
        port: port.parse().ok()?,
    })
}
