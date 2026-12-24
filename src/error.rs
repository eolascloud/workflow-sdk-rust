use std::fmt;

/// The result of this crate's functions.
pub type Result<T> = std::result::Result<T, Error>;

/// What can go wrong between your program and Eolas.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// You passed something that can't work.
    InvalidArgument(String),
    /// Eolas refused a connection or a webhook.
    Refused {
        /// 401: wrong secret or signature, or an expired token. 403: this address isn't allowed, or
        /// the token was used. 404: unknown URL. 402: out of credits. 429: too many requests.
        status: u16,
        /// What Eolas said.
        message: String,
    },
    /// Eolas refused to start the run, for instance because your credits ran out.
    RunRefused(String),
    /// Eolas could not be reached, or something else answered.
    Unreachable(String),
    /// The connection ended. A run that was going continues in Eolas, but is no longer followed.
    ConnectionLost,
    /// It took longer than you allowed.
    TimedOut,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::InvalidArgument(what) => f.write_str(what),
            Error::Refused { status, message } => write!(f, "Eolas refused with HTTP {status}: {message}"),
            Error::RunRefused(why) => write!(f, "Eolas did not start the run: {why}"),
            Error::Unreachable(why) => write!(f, "could not reach Eolas: {why}"),
            Error::ConnectionLost => f.write_str("the connection to Eolas was lost"),
            Error::TimedOut => f.write_str("Eolas did not answer in time"),
        }
    }
}

impl std::error::Error for Error {}
