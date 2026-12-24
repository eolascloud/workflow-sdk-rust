use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{interval_at, timeout, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as SocketError, Message};
use tokio_tungstenite::{connect_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream};
use url::Url;

use crate::run::{text_of, Followed, Run, RunResult};
use crate::token::{create_access_token, object, visitor_access, Scope, VisitorAccess};
use crate::{Error, Result};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type TokenFuture = Pin<Box<dyn Future<Output = std::result::Result<String, Box<dyn std::error::Error + Send + Sync>>> + Send>>;

/// The largest message to accept.
const MAX_MESSAGE: usize = 32 << 20;
/// A ping notices a connection that died silently.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENT_FOR: Duration = Duration::from_secs(60);

/// The workflow a client is connected to.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkflowInfo {
    /// The workflow's number.
    pub workflow_id: i64,
    /// The workflow's name.
    pub title: String,
    /// The inputs the workflow declares.
    pub inputs: Vec<InputField>,
}

/// One declared input of a workflow.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InputField {
    /// The name to use in the inputs of a run.
    pub key: String,
    /// What to show people.
    pub label: String,
    /// For instance `text`, `number` or `boolean`.
    pub kind: String,
    /// Whether the workflow needs it.
    pub required: bool,
    /// Used when you leave the input out.
    pub default: Value,
}

enum Auth {
    Secret(String),
    Token(Mutex<Option<String>>),
    Provider(Box<dyn Fn() -> TokenFuture + Send + Sync>),
}

/// A live connection to one Eolas workflow.
///
/// It connects when you start a run, and again when the connection was lost since. Clones share
/// the connection. It closes when the last clone and the last run are dropped.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    url: Url,
    auth: Auth,
    origin: Option<HeaderValue>,
    timeout: Duration,
    connection: tokio::sync::Mutex<Option<(WorkflowInfo, Link)>>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("url", &self.inner.url.as_str()).finish_non_exhaustive()
        // Never the secret.
    }
}

/// Prepares a [`Client`]. See [`Client::builder`].
pub struct ClientBuilder {
    url: String,
    auth: Option<Auth>,
    origin: Option<String>,
    timeout: Duration,
}

impl ClientBuilder {
    /// The secret from the workflow's **Workflow SDK** step. **Only on your own server or
    /// computer**: anybody can read what's inside a program you give away.
    pub fn secret(mut self, secret: impl Into<String>) -> Self {
        self.auth = Some(Auth::Secret(secret.into()));
        self
    }

    /// An access token your server made. It works for one connection.
    pub fn access_token(mut self, token: impl Into<String>) -> Self {
        self.auth = Some(Auth::Token(Mutex::new(Some(token.into()))));
        self
    }

    /// Asks *your* server for a new access token, for every connection. For programs you give away.
    pub fn token_provider<F, Fut, E>(mut self, provider: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<String, E>> + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.auth = Some(Auth::Provider(Box::new(move || {
            let token = provider();
            Box::pin(async move { token.await.map_err(Into::into) })
        })));
        self
    }

    /// How long connecting and starting a run may take. 15 seconds, unless you change it.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sent to Eolas, for the step's list of allowed origins, such as `https://www.example.com`.
    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = Some(origin.into());
        self
    }

    /// Checks everything. It doesn't connect yet.
    pub fn build(self) -> Result<Client> {
        let auth = match self.auth {
            Some(Auth::Secret(secret)) if secret.is_empty() => None,
            auth => auth,
        };
        let auth = auth.ok_or_else(|| Error::InvalidArgument("pass a secret, an access token or a token provider".into()))?;
        let origin = self.origin.map(|o| HeaderValue::from_str(&o)).transpose();
        let inner = Inner {
            url: parse_url(&self.url)?,
            auth,
            origin: origin.map_err(|_| Error::InvalidArgument("the origin has characters that aren't allowed".into()))?,
            timeout: self.timeout,
            connection: tokio::sync::Mutex::new(None),
        };
        Ok(Client { inner: Arc::new(inner) })
    }
}

impl Client {
    /// A client for your own server or computer, with the URL and the secret from the workflow's
    /// **Workflow SDK** step.
    pub fn new(url: impl Into<String>, secret: impl Into<String>) -> Result<Self> {
        Self::builder(url).secret(secret).build()
    }

    /// A client with other settings, such as an access token.
    pub fn builder(url: impl Into<String>) -> ClientBuilder {
        ClientBuilder { url: url.into(), auth: None, origin: None, timeout: Duration::from_secs(15) }
    }

    /// Opens the connection, and describes the workflow. [`run`](Self::run) connects for you.
    pub async fn connect(&self) -> Result<WorkflowInfo> {
        Ok(self.connection().await?.0)
    }

    /// Starts a run. Follow it with [`Run::next`], or wait for its [`result`](crate::RunHandle::result).
    ///
    /// `inputs` become `{{input.<name>}}` in the workflow: a `json!({…})`, a map or your own
    /// struct. `()` for none.
    pub async fn run(&self, inputs: impl Serialize) -> Result<Run> {
        let message = json!({ "type": "run", "input_data": object(inputs)? });
        let (_, link) = self.connection().await?;
        let (started, answer) = oneshot::channel();
        {
            let mut state = link.lock();
            if state.closed {
                return Err(Error::ConnectionLost);
            }
            state.starting.push_back(started); // With the message, so the answers come in order.
            link.send(&message)?;
        }
        match timeout(self.inner.timeout, answer).await {
            Ok(answer) => answer.unwrap_or(Err(Error::ConnectionLost)),
            Err(_) => Err(Error::TimedOut), // If it starts after all, it is cancelled.
        }
    }

    /// Starts a run and waits for its result. A run that takes longer than `limit` is cancelled.
    pub async fn run_and_wait(&self, inputs: impl Serialize, limit: Duration) -> Result<RunResult> {
        let run = self.run(inputs).await?.handle(); // Dropping the events: nobody reads them.
        match timeout(limit, run.result()).await {
            Ok(result) => result,
            Err(_) => {
                let _ = run.cancel();
                Err(Error::TimedOut)
            }
        }
    }

    /// What a visitor's browser or app needs to start one run by itself, for instance a live call.
    /// Needs the client's secret. See [`visitor_access`](crate::visitor_access()).
    pub fn visitor_access(&self, inputs: impl Serialize, lifetime: Duration) -> Result<VisitorAccess> {
        match &self.inner.auth {
            Auth::Secret(secret) => visitor_access(self.inner.url.as_str(), secret, inputs, lifetime),
            _ => Err(Error::InvalidArgument("only a client with the secret can do this".into())),
        }
    }

    /// Closes the connection now. Runs go on in Eolas, but are no longer followed.
    pub async fn close(&self) {
        if let Some((_, link)) = self.inner.connection.lock().await.take() {
            link.lock().lose();
            let _ = link.sender.send(Message::Close(None));
        }
    }

    async fn connection(&self) -> Result<(WorkflowInfo, Link)> {
        let mut connection = self.inner.connection.lock().await;
        if let Some((info, link)) = connection.as_ref().filter(|(_, link)| !link.lock().closed) {
            return Ok((info.clone(), link.clone()));
        }
        *connection = None;
        let opened = timeout(self.inner.timeout, self.inner.open()).await.unwrap_or(Err(Error::TimedOut))?;
        Ok(connection.insert(opened).clone())
    }
}

impl Inner {
    async fn token(&self) -> Result<String> {
        match &self.auth {
            Auth::Secret(secret) => {
                // A token works once, and two made in the same second would be the same.
                let mut random = [0u8; 2];
                let _ = getrandom::fill(&mut random);
                let lifetime = Duration::from_secs(60 + u64::from(u16::from_le_bytes(random)) % 600);
                create_access_token(&public_token(&self.url), secret, lifetime, Scope::OwnRuns)
            }
            Auth::Token(token) => token.lock().unwrap_or_else(PoisonError::into_inner).take().ok_or_else(|| {
                Error::InvalidArgument("an access token works for one connection: use token_provider to connect again".into())
            }),
            Auth::Provider(provider) => provider().await.map_err(|e| Error::Unreachable(format!("no access token: {e}"))),
        }
    }

    async fn open(&self) -> Result<(WorkflowInfo, Link)> {
        let mut attempt = 1;
        let mut socket = loop {
            match self.dial(&self.token().await?).await {
                Err(Error::Refused { status: 403, message })
                    if attempt < 3 && message.contains("already used") && matches!(self.auth, Auth::Secret(_)) =>
                {
                    attempt += 1;
                }
                other => break other?,
            }
        };
        let hello = loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => break serde_json::from_str::<Value>(&text).unwrap_or_default(),
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Err(error)) => return Err(Error::Unreachable(error.to_string())),
                _ => return Err(Error::Unreachable("the connection was closed at once".into())),
            }
        };
        if hello["type"] != "connected" {
            return Err(Error::Unreachable("the server did not say which workflow it is".into()));
        }
        let fields = hello["input_schema"].as_array().into_iter().flatten();
        let info = WorkflowInfo {
            workflow_id: hello["workflow_id"].as_i64().unwrap_or_default(),
            title: text_of(&hello["workflow_title"]),
            inputs: fields
                .map(|field| InputField {
                    key: text_of(&field["key"]),
                    label: text_of(field.get("label").unwrap_or(&field["key"])),
                    kind: field["type"].as_str().unwrap_or("text").to_owned(),
                    required: field["required"] == true,
                    default: field["default"].clone(),
                })
                .collect(),
        };
        let host = self.url.host_str().unwrap_or_default();
        let state = State {
            workflow_id: info.workflow_id,
            binary: !host.ends_with(".eolas.cloud") || host == "api.eolas.cloud",
            closed: false,
            starting: VecDeque::new(),
            runs: HashMap::new(),
            latest: None,
        };
        let (sender, outgoing) = mpsc::unbounded_channel();
        let link = Link { sender, state: Arc::new(Mutex::new(state)) };
        let (sink, stream) = socket.split();
        tokio::spawn(write(sink, outgoing));
        tokio::spawn(read(stream, link.sender.downgrade(), link.state.clone()));
        Ok((info, link))
    }

    async fn dial(&self, token: &str) -> Result<Socket> {
        let mut url = self.url.clone();
        url.query_pairs_mut().append_pair("t", token);
        let mut request = url.as_str().into_client_request().map_err(|e| Error::InvalidArgument(e.to_string()))?;
        let headers = request.headers_mut();
        headers.insert("User-Agent", HeaderValue::from_static(concat!("eolas-workflow-sdk-rust/", env!("CARGO_PKG_VERSION"))));
        if let Some(origin) = &self.origin {
            headers.insert("Origin", origin.clone());
        }
        let limits = WebSocketConfig::default().max_message_size(Some(MAX_MESSAGE)).max_frame_size(Some(MAX_MESSAGE));
        let connecting = connect_async_tls_with_config(request, Some(limits), true, Some(Connector::Rustls(tls())));
        match Box::pin(connecting).await {
            Ok((socket, _)) => Ok(socket),
            Err(SocketError::Http(response)) => Err(Error::Refused {
                status: response.status().as_u16(),
                message: response.body().as_ref().map(|b| String::from_utf8_lossy(b).trim().to_owned()).unwrap_or_default(),
            }),
            Err(error) => Err(Error::Unreachable(error.to_string())),
        }
    }
}

/// Its own settings, so it doesn't matter what the rest of your program chose for rustls.
fn tls() -> Arc<rustls::ClientConfig> {
    let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("it supports TLS 1.2 and 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    Arc::new(config)
}

/// The way to an open connection. It stays open while somebody holds one.
#[derive(Clone)]
pub(crate) struct Link {
    pub(crate) sender: mpsc::UnboundedSender<Message>,
    state: Arc<Mutex<State>>,
}

impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Link")
    }
}

impl Link {
    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    pub(crate) fn follows(&self, run: i64) -> bool {
        self.lock().runs.contains_key(&run)
    }

    pub(crate) fn send(&self, message: &Value) -> Result<()> {
        self.sender.send(Message::text(message.to_string())).map_err(|_| Error::ConnectionLost)
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

struct State {
    workflow_id: i64,
    binary: bool,
    closed: bool,
    starting: VecDeque<oneshot::Sender<Result<Run>>>,
    runs: HashMap<i64, Followed>,
    latest: Option<i64>,
}

impl State {
    fn lose(&mut self) {
        self.closed = true;
        self.starting.clear(); // Whoever waits for them sees that the connection was lost.
        self.runs.drain().for_each(|(_, run)| run.lost());
    }

    fn handle(&mut self, message: Value, link: Option<Link>) {
        let id = message["run_id"].as_i64();
        match (message["type"].as_str().unwrap_or_default(), id) {
            ("run_started", Some(id)) => {
                let (Some(starting), Some(link)) = (self.starting.pop_front(), link) else { return };
                let (followed, run) = Followed::new(id, link.clone());
                if starting.send(Ok(run)).is_ok() {
                    self.runs.insert(id, followed);
                    self.latest = Some(id);
                } else {
                    let _ = link.send(&json!({ "type": "cancel", "run_id": id }));
                    // Nobody waits for it any more.
                }
            }
            ("error", id) => {
                let reason = message["message"].as_str().unwrap_or("Eolas reported an error").to_owned();
                if let (None, Some(starting)) = (id, if id.is_none() { self.starting.pop_front() } else { None }) {
                    let _ = starting.send(Err(Error::RunRefused(reason)));
                } else if let Some(run) = id.or(self.latest).and_then(|id| self.runs.get(&id)) {
                    run.refused(reason);
                }
            }
            // Runs of sub-workflows report here too, under their own workflow.
            (_, Some(id)) if message["workflow_id"].as_i64().unwrap_or(self.workflow_id) == self.workflow_id => {
                let ended = self.runs.get_mut(&id).is_some_and(|run| run.handle(message, link.as_ref(), self.binary));
                if ended {
                    self.runs.remove(&id);
                }
            }
            _ => {}
        }
    }
}

async fn read(mut stream: SplitStream<Socket>, sender: mpsc::WeakUnboundedSender<Message>, state: Arc<Mutex<State>>) {
    while let Ok(Some(Ok(message))) = timeout(SILENT_FOR, stream.next()).await {
        let Message::Text(text) = message else { continue };
        if let Ok(message) = serde_json::from_str::<Value>(&text) {
            let link = sender.upgrade().map(|sender| Link { sender, state: state.clone() });
            lock(&state).handle(message, link);
        }
    }
    lock(&state).lose();
}

async fn write(mut sink: SplitSink<Socket, Message>, mut outgoing: mpsc::UnboundedReceiver<Message>) {
    let mut pings = interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    loop {
        let message = tokio::select! {
            message = outgoing.recv() => message.unwrap_or(Message::Close(None)),
            _ = pings.tick() => Message::Ping(Default::default()),
        };
        let last = matches!(message, Message::Close(_));
        if sink.send(message).await.is_err() || last {
            return;
        }
    }
}

/// Where every connection is encrypted.
pub(crate) fn is_eolas_cloud(host: &str) -> bool {
    host == "eolas.cloud" || host.ends_with(".eolas.cloud")
}

/// Checks a workflow's URL. Accepts ws, wss, http and https.
pub(crate) fn parse_url(text: &str) -> Result<Url> {
    let wrong = || Error::InvalidArgument("the URL must look like wss://api.eolas.cloud/api/wf-external/<public token>".into());
    let mut url = Url::parse(text.trim()).map_err(|_| wrong())?;
    let host = url.host_str().ok_or_else(wrong)?;
    let scheme = match url.scheme() {
        "https" | "wss" => "wss",
        "http" | "ws" if is_eolas_cloud(host) => "wss", // Always encrypted.
        "http" | "ws" => "ws",
        _ => return Err(wrong()),
    };
    // Changing between these is always allowed by the URL standard: all four are "special".
    url.set_scheme(scheme).map_err(|()| wrong())?;
    let path = url.path().trim_end_matches('/').to_owned();
    match path.rsplit_once("/api/wf-external/") {
        Some((_, token)) if !token.is_empty() && !token.contains('/') => {}
        _ => return Err(wrong()),
    }
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

pub(crate) fn public_token(url: &Url) -> String {
    let encoded = url.path().rsplit('/').next().unwrap_or_default();
    // A query's rules for "%2F" are the path's; a "+" is only a space in a query.
    let pair = format!("t={}", encoded.replace('+', "%2B"));
    let token = url::form_urlencoded::parse(pair.as_bytes()).next().map(|(_, token)| token.into_owned());
    token.unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_urls() {
        let url = parse_url("http://api.eolas.cloud/api/wf-external/a%2Fb+c/?x=1").unwrap();
        assert_eq!((url.as_str(), public_token(&url).as_str()), ("wss://api.eolas.cloud/api/wf-external/a%2Fb+c", "a/b+c"));
        assert_eq!(parse_url("ws://eolas.cloud/api/wf-external/k").unwrap().scheme(), "wss");
        assert_eq!(parse_url("https://x.test:8443/e/api/wf-external/k").unwrap().as_str(), "wss://x.test:8443/e/api/wf-external/k");
        for wrong in ["", "x", "javascript:alert(1)", "https://eolas.cloud", "wss://api.eolas.cloud/api/wf-external/"] {
            assert!(parse_url(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn never_shows_the_secret() {
        let client = Client::new("wss://api.eolas.cloud/api/wf-external/p", "hidden-secret").unwrap();
        assert!(!format!("{client:?}").contains("hidden"));
    }
}
