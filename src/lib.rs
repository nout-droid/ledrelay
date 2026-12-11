//! Doorgeefluik voor LED Designer.
//!
//! Twee Macs die samenwerken maar niet op hetzelfde netwerk zitten, kunnen elkaar niet rechtstreeks
//! bereiken. Allebei bellen ze dan dit doorgeefluik, dat de twee verbindingen aan elkaar knoopt en de bytes
//! ongezien doorgeeft. Wat erdoor gaat is al versleuteld door de app (SPAKE2 met de code van zes tekens,
//! daarna ChaCha20-Poly1305); de code zelf komt hier nooit langs. Het doorgeefluik weet dus wie met wie
//! verbonden is en hoeveel bytes er gaan, niet wat erin staat.
//!
//! Het protocol, allemaal WebSocket:
//! - `/v1/host`: wie deelt. Eerste bericht `{"new":true}` geeft een kamer: `{"room":"ABCDE23456","token":"…"}`.
//!   De kamer volgt uit het token (`room_for`). Na een haperende verbinding komt hij terug met
//!   `{"room":…,"token":…,"claim":true}`: dezelfde kamer, ook als het doorgeefluik intussen herstartte en de
//!   kamer niet meer kende; alleen wie het token heeft kan hem zo terugkrijgen. Zolang hij verbonden is krijgt
//!   hij per nieuwe deelnemer `{"incoming":"<id>"}`. `{"bye":true}` doet de kamer meteen dicht, ook de lijnen
//!   die er nog lopen.
//! - `/v1/join/<kamer>`: wie meedoet. Een onbekende kamer krijgt al bij het opbellen HTTP 404.
//! - `/v1/accept/<kamer>/<id>`: wie deelt neemt die deelnemer aan; eerste bericht `{"token":…}`. Daarna
//!   gaan binaire berichten tussen de twee heen en weer.
//! - `GET /gezond` (gewoon HTTP): `ok`, voor de hostingpartij.

use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use rand::Rng;
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

/// Dezelfde tekens als de code in de app: geen 0/O en 1/I/L door elkaar.
pub const ALPHABET: &[u8] = b"ABCDEFGHJKMNPQRSTUVWXYZ23456789";
/// Tien tekens: ruim 49 bits, en met de grenzen hieronder niet te raden. Raden helpt ook niet veel: zonder de
/// code van zes tekens komt niemand verder dan de handdruk, en na tien foute codes sluit de app de deur.
pub const ROOM_LEN: usize = 10;

/// Sluitcodes die de app herkent.
pub const CLOSE_NO_ACCEPT: u16 = 4408;
pub const CLOSE_GONE: u16 = 4404;
pub const CLOSE_REFUSED: u16 = 4403;
pub const CLOSE_TOO_MANY: u16 = 4429;

/// Zo lang mag één bericht of het sluiten duren; een kant die niet leest houdt niets langer vast.
const SEND_WITHIN: Duration = Duration::from_secs(5);
/// Hetzelfde voor doorgeven: ruimer, want een stuk van 64 KB over een trage lijn mag even duren.
const FORWARD_WITHIN: Duration = Duration::from_secs(30);
/// Zo lang wacht het doorgeefluik na zijn sluitframe op dat van de andere kant (zie `finish`).
const CLOSE_WITHIN: Duration = Duration::from_secs(3);

#[derive(Clone, Debug)]
pub struct Limits {
    pub rooms: usize,
    pub rooms_per_ip: usize,
    pub new_rooms_per_ip_per_min: usize,
    /// Nieuwe kamers per minuut per grove reeks (IPv6 per /48): één klant met een hele reeks adressen telt één keer.
    pub new_rooms_per_wide_per_min: usize,
    /// Nieuwe kamers per minuut, alles bij elkaar.
    pub new_rooms_per_min: usize,
    pub joins_per_ip_per_min: usize,
    pub pending_per_room: usize,
    pub pipes_per_room: usize,
    /// Grootste WebSocket-bericht. De app hakt alles in stukken van hooguit 64 KB.
    pub max_message: usize,
    /// Zoveel mag er per verbinding klaarstaan om te versturen.
    pub max_write_buffer: usize,
    /// Zo lang wacht een deelnemer tot wie deelt hem aanneemt. Korter dan de handdruk van de app (8 s), zodat
    /// de deelnemer de echte reden hoort.
    pub accept_within: Duration,
    /// Zo lang blijft een kamer bestaan nadat wie deelt wegviel: genoeg om na een hapering terug te komen.
    pub grace: Duration,
    /// Hetzelfde voor een kamer waar nog nooit iemand in kwam.
    pub grace_unused: Duration,
    /// Wat een deelnemer al mag sturen voor hij aangenomen is (zijn eerste handdruk).
    pub buffer_before_accept: usize,
    /// Een doorgeefverbinding waar zo lang niets over gaat, gaat dicht. De app stuurt elke 3 s iets.
    pub idle: Duration,
    /// Binnen deze tijd moeten de eerste bytes er zijn.
    pub first_bytes_within: Duration,
    /// Binnen deze tijd moet het eerste bericht er zijn.
    pub first_message_within: Duration,
    /// Binnen deze tijd moet het opbellen (HTTP en WebSocket) rond zijn.
    pub handshake_within: Duration,
    /// Zoveel verbindingen tegelijk, alles bij elkaar.
    pub connections: usize,
    /// Zoveel verbindingen tegelijk per adres (IPv6 per /64).
    pub connections_per_ip: usize,
    /// Zoveel verbindingen tegelijk per adres die nog aan het opbellen zijn. Alleen zonder proxy ervoor: achter
    /// een proxy komt alles van de proxy, en moet die per beller begrenzen.
    pub calling_per_ip: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            rooms: 2000,
            // Een kantoor of een locatie zit achter één adres: ruim genoeg voor een paar collega's die tegelijk delen.
            rooms_per_ip: 8,
            new_rooms_per_ip_per_min: 10,
            new_rooms_per_wide_per_min: 30,
            new_rooms_per_min: 600,
            joins_per_ip_per_min: 30,
            pending_per_room: 8,
            pipes_per_room: 32,
            max_message: 128 * 1024,
            max_write_buffer: 512 * 1024,
            accept_within: Duration::from_secs(6),
            grace: Duration::from_secs(600),
            grace_unused: Duration::from_secs(60),
            buffer_before_accept: 64 * 1024,
            idle: Duration::from_secs(120),
            first_bytes_within: Duration::from_secs(2),
            first_message_within: Duration::from_secs(5),
            handshake_within: Duration::from_secs(10),
            connections: 4096,
            connections_per_ip: 128,
            calling_per_ip: 32,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Config {
    pub limits: Limits,
    /// Achter een proxy (Fly, Render …): de kop met het echte adres van de beller, bijvoorbeeld `fly-client-ip`.
    /// Leeg: het adres van de verbinding zelf.
    pub ip_header: Option<String>,
}

type Ws = WebSocketStream<TcpStream>;

/// Wat een verbinding vasthoudt zolang hij leeft: een plaats in het geheel en een plaats bij zijn adres.
struct Seat {
    _total: OwnedSemaphorePermit,
    _mine: Option<Held>,
}

struct Room {
    token: String,
    ip: IpAddr,
    /// Berichten naar de verbinding van wie deelt (met het volgnummer van die verbinding); `None` als die even weg is.
    host: Option<(u64, mpsc::UnboundedSender<String>)>,
    host_gone_at: Option<Instant>,
    /// Deelnemers die wachten tot ze aangenomen zijn, met de lijn naar wie deelt als die opneemt.
    pending: HashMap<String, oneshot::Sender<(Ws, Seat)>>,
    pipes: usize,
    /// Is er ooit iemand binnengekomen? Zo niet, dan ruimt hij sneller op.
    joined: bool,
    /// Wordt `true` als de kamer dichtgaat; de lijnen die er nog lopen stoppen dan ook. Weg (opgeruimd) telt ook.
    closed: watch::Sender<bool>,
}

#[derive(Default)]
struct State {
    rooms: HashMap<String, Room>,
    new_rooms: HashMap<IpAddr, VecDeque<Instant>>,
    new_rooms_wide: HashMap<IpAddr, VecDeque<Instant>>,
    joins: HashMap<IpAddr, VecDeque<Instant>>,
    created: VecDeque<Instant>,
}

/// Vergeet wat langer dan een minuut geleden was.
fn prune(q: &mut VecDeque<Instant>) {
    let now = Instant::now();
    while q.front().is_some_and(|t| now.duration_since(*t) > Duration::from_secs(60)) {
        q.pop_front();
    }
}

/// Hoeveel er binnen een minuut was; telt deze mee als hij nog past.
fn within_minute(q: &mut VecDeque<Instant>, max: usize) -> bool {
    let now = Instant::now();
    prune(q);
    if q.len() >= max {
        return false;
    }
    q.push_back(now);
    true
}

fn within_rate(log: &mut HashMap<IpAddr, VecDeque<Instant>>, ip: IpAddr, max: usize) -> bool {
    within_minute(log.entry(ip).or_default(), max)
}

/// Het adres zoals de grenzen het tellen: IPv4 zoals het is, IPv6 per /64 (één aansluiting heeft er een hele
/// reeks van).
pub fn bucket(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(_) => ip,
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => {
                let mut s = v6.segments();
                s[4..].fill(0);
                IpAddr::V6(Ipv6Addr::from(s))
            }
        },
    }
}

/// Een grovere reeks: IPv6 per /48 (wat één klant hooguit krijgt), IPv4 zoals het is.
pub fn wide(ip: IpAddr) -> IpAddr {
    match bucket(ip) {
        IpAddr::V6(v6) => {
            let mut s = v6.segments();
            s[3..].fill(0);
            IpAddr::V6(Ipv6Addr::from(s))
        }
        v4 => v4,
    }
}

/// Is er binnen de minuut nog plaats, zonder mee te tellen?
fn room_left(q: &mut VecDeque<Instant>, max: usize) -> bool {
    prune(q);
    q.len() < max
}

/// Telt verbindingen per adres.
#[derive(Default)]
struct Gauge(Mutex<HashMap<IpAddr, usize>>);

struct Held(Arc<Gauge>, IpAddr);

impl Gauge {
    fn take(self: &Arc<Self>, ip: IpAddr, max: usize) -> Option<Held> {
        let mut m = self.0.lock().ok()?;
        let n = m.entry(ip).or_insert(0);
        if *n >= max {
            return None;
        }
        *n += 1;
        Some(Held(self.clone(), ip))
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if let Ok(mut m) = self.0 .0.lock() {
            if let Some(n) = m.get_mut(&self.1) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    m.remove(&self.1);
                }
            }
        }
    }
}

fn random_from(alphabet: &[u8], n: usize) -> String {
    let mut rng = rand::rngs::OsRng;
    (0..n).map(|_| alphabet[rng.gen_range(0..alphabet.len())] as char).collect()
}

/// De kamer die bij een token hoort. Wie een kamer kent maar het token niet, kan hem dus niet opeisen.
pub fn room_for(token: &str) -> String {
    let hash = Sha256::digest(token.as_bytes());
    let mut n = u128::from_be_bytes(hash[..16].try_into().unwrap_or([0; 16]));
    (0..ROOM_LEN)
        .map(|_| {
            let c = ALPHABET[(n % ALPHABET.len() as u128) as usize];
            n /= ALPHABET.len() as u128;
            c as char
        })
        .collect()
}

/// Vergelijkt zonder eerder te stoppen bij het eerste verschil.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

static NEXT_HOST: AtomicU64 = AtomicU64::new(1);

fn valid_room(r: &str) -> bool {
    r.len() == ROOM_LEN && r.bytes().all(|b| ALPHABET.contains(&b))
}

fn valid_token(t: &str) -> bool {
    t.len() == 32 && t.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub struct Relay {
    state: Mutex<State>,
    config: Config,
    open: Arc<Semaphore>,
    calling: Arc<Gauge>,
    connected: Arc<Gauge>,
}

impl Relay {
    pub fn new(config: Config) -> Arc<Relay> {
        let open = Arc::new(Semaphore::new(config.limits.connections));
        Arc::new(Relay { state: Mutex::new(State::default()), config, open, calling: Arc::default(), connected: Arc::default() })
    }

    /// Hoeveel kamers er zijn (voor de proeven en het logboek).
    pub fn rooms(&self) -> usize {
        self.state.lock().map(|s| s.rooms.len()).unwrap_or(0)
    }

    /// Ruimt kamers op waarvan wie deelt te lang weg is, en oude tellingen. Een opgeruimde kamer neemt zijn
    /// lijnen mee.
    fn sweep(&self) {
        let (grace, unused) = (self.config.limits.grace, self.config.limits.grace_unused);
        if let Ok(mut guard) = self.state.lock() {
            let s = &mut *guard;
            s.rooms.retain(|_, r| r.host.is_some() || r.host_gone_at.is_none_or(|t| t.elapsed() < if r.joined { grace } else { unused }));
            let now = Instant::now();
            for log in [&mut s.new_rooms, &mut s.new_rooms_wide, &mut s.joins] {
                log.retain(|_, q| q.back().is_some_and(|t| now.duration_since(*t) < Duration::from_secs(60)));
            }
            prune(&mut s.created);
        }
    }
}

/// Luistert en bedient tot het programma stopt.
pub async fn serve(listener: TcpListener, relay: Arc<Relay>) {
    let sweeper = relay.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            sweeper.sweep();
        }
    });
    loop {
        let Ok((stream, from)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        // Vol, in het geheel of (zonder proxy) bij dit adres: deze meteen dicht.
        let Ok(total) = relay.open.clone().try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let calling = match relay.config.ip_header {
            Some(_) => None,
            None => match relay.calling.take(bucket(from.ip()), relay.config.limits.calling_per_ip) {
                Some(h) => Some(h),
                None => {
                    drop(stream);
                    continue;
                }
            },
        };
        let relay = relay.clone();
        tokio::spawn(async move {
            let _ = stream.set_nodelay(true);
            handle(stream, from, relay, total, calling).await;
        });
    }
}

/// Voor de proeven en de zelftest van de app: een doorgeefluik op 127.0.0.1 met een vrije poort.
pub async fn spawn_local(config: Config) -> std::io::Result<(SocketAddr, Arc<Relay>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let relay = Relay::new(config);
    tokio::spawn(serve(listener, relay.clone()));
    Ok((addr, relay))
}

enum Route {
    Host,
    Join(String),
    Accept(String, String),
}

fn route(path: &str) -> Option<Route> {
    let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
    match parts.as_slice() {
        ["v1", "host"] => Some(Route::Host),
        ["v1", "join", room] if valid_room(room) => Some(Route::Join(room.to_string())),
        ["v1", "accept", room, id] if valid_room(room) && id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()) => {
            Some(Route::Accept(room.to_string(), id.to_string()))
        }
        _ => None,
    }
}

fn refuse(status: u16, text: &str) -> ErrorResponse {
    let mut r = http::Response::new(Some(text.to_string()));
    *r.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::BAD_REQUEST);
    r
}

enum First {
    Health,
    Other,
    /// Binnen de tijd niets gezegd: ophangen.
    Silent,
}

/// `GET /gezond`: voor de hostingpartij, die wil weten of het doorgeefluik leeft. Kijkt naar de eerste bytes
/// zonder ze te lezen, zodat een WebSocket gewoon doorgaat.
async fn first(stream: &mut TcpStream, within: Duration) -> First {
    const ASK: &[u8] = b"GET /gezond ";
    let mut head = [0u8; 12];
    let peeked = tokio::time::timeout(within, async {
        loop {
            match stream.peek(&mut head).await {
                Ok(n) if n >= ASK.len() || n == 0 || !ASK.starts_with(&head[..n]) => return n,
                Ok(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                Err(_) => return 0,
            }
        }
    })
    .await;
    match peeked {
        Err(_) | Ok(0) => First::Silent,
        Ok(n) if n >= ASK.len() && head == *ASK => First::Health,
        Ok(_) => First::Other,
    }
}

async fn healthy(mut stream: TcpStream) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    // Eerst de vraag lezen (tot de lege regel, hooguit 4 KB): wie een socket met ongelezen bytes sluit, stuurt
    // een reset in plaats van het antwoord.
    let mut read = Vec::new();
    let mut buf = [0u8; 1024];
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while read.len() < 4096 && !read.windows(4).any(|w| w == b"\r\n\r\n") {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => read.extend_from_slice(&buf[..n]),
            }
        }
    })
    .await;
    let _ = tokio::time::timeout(SEND_WITHIN, stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")).await;
    let _ = stream.shutdown().await;
}

/// Het adres van de beller: uit de kop van de proxy (de laatste waarde van de laatste regel: die zette de
/// proxy zelf; wat de beller meestuurde staat ervoor), anders dat van de verbinding.
pub fn caller(req: &Request, header: Option<&str>, from: IpAddr) -> IpAddr {
    let given = header
        .and_then(|h| req.headers().get_all(h).iter().next_back())
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.rsplit(',').next())
        .map(str::trim)
        .and_then(|v| v.parse::<IpAddr>().ok().or_else(|| v.parse::<SocketAddr>().ok().map(|a| a.ip())));
    bucket(given.unwrap_or(from))
}

async fn handle(mut stream: TcpStream, from: SocketAddr, relay: Arc<Relay>, total: OwnedSemaphorePermit, calling: Option<Held>) {
    match first(&mut stream, relay.config.limits.first_bytes_within).await {
        First::Health => return healthy(stream).await,
        First::Silent => return,
        First::Other => {}
    }
    let limits = relay.config.limits.clone();
    let mut seen: Option<(Route, IpAddr)> = None;
    let header = relay.config.ip_header.clone();
    let check = relay.clone();
    let callback = |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
        let ip = caller(req, header.as_deref(), from.ip());
        let Some(r) = route(req.uri().path()) else { return Err(refuse(404, "onbekend")) };
        if let Route::Join(room) = &r {
            let Ok(mut s) = check.state.lock() else { return Err(refuse(503, "bezet")) };
            // Eerst tellen, dan pas zeggen of de kamer bestaat: anders is zoeken naar kamers gratis.
            if !within_rate(&mut s.joins, ip, limits.joins_per_ip_per_min) {
                return Err(refuse(429, "te vaak"));
            }
            let Some(room) = s.rooms.get(room) else { return Err(refuse(404, "onbekende kamer")) };
            if room.pending.len() >= limits.pending_per_room || room.pipes >= limits.pipes_per_room {
                return Err(refuse(429, "vol"));
            }
        }
        seen = Some((r, ip));
        Ok(resp)
    };
    let config = WebSocketConfig::default()
        .max_message_size(Some(limits.max_message))
        .max_frame_size(Some(limits.max_message))
        .max_write_buffer_size(limits.max_write_buffer);
    let Ok(Ok(ws)) = tokio::time::timeout(limits.handshake_within, tokio_tungstenite::accept_hdr_async_with_config(stream, callback, Some(config))).await else { return };
    drop(calling);
    let Some((r, ip)) = seen else { return };
    let Some(mine) = relay.connected.take(ip, limits.connections_per_ip) else {
        return close(ws, CLOSE_TOO_MANY, "te veel verbindingen vanaf dit adres").await;
    };
    let seat = Seat { _total: total, _mine: Some(mine) };
    match r {
        Route::Host => host(ws, ip, relay).await,
        Route::Join(room) => join(ws, room, relay).await,
        Route::Accept(room, id) => accept(ws, seat, room, id, relay).await,
    }
}

async fn close(ws: Ws, code: u16, reason: &str) {
    finish(ws, Some(CloseFrame { code: CloseCode::from(code), reason: reason.into() })).await;
}

/// Sluit een verbinding zoals RFC 6455 §7 het vraagt: het sluitframe sturen (of het antwoord op dat van de
/// andere kant), wachten tot de andere kant het zijne terugstuurt of het opgeeft, en dan pas de TCP-verbinding
/// dicht met een FIN (eerder viel hij direct, met een RST).
///
/// Let op, gemeten op Render op 11-12-2026, vóór én na deze functie: een sluitframe van het doorgeefluik komt
/// daar niet bij de app aan. De app krijgt pas na 20 tot 30 s een kale 1006 en dus geen sluitcode (4404, 4408,
/// 4403, 4429). Een gewoon bericht vlak voor het sluiten komt wel aan. Lokaal gaat alles goed. Zie
/// docs/DOORGEEFLUIK.md in led-designer, "C. Render".
async fn finish(mut ws: Ws, frame: Option<CloseFrame>) {
    use tokio::io::AsyncWriteExt;
    let _ = tokio::time::timeout(SEND_WITHIN, ws.close(frame)).await;
    let _ = tokio::time::timeout(CLOSE_WITHIN, async { while let Some(Ok(_)) = ws.next().await {} }).await;
    let _ = tokio::time::timeout(Duration::from_secs(1), ws.get_mut().shutdown()).await;
}

async fn send(ws: &mut Ws, m: Message) -> bool {
    matches!(tokio::time::timeout(SEND_WITHIN, ws.send(m)).await, Ok(Ok(())))
}

/// Het eerste tekstbericht als JSON, binnen de tijd.
async fn first_json(ws: &mut Ws, within: Duration) -> Option<serde_json::Value> {
    let deadline = tokio::time::sleep(within);
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            _ = &mut deadline => return None,
            m = ws.next() => match m {
                Some(Ok(Message::Text(t))) => return serde_json::from_str(t.as_str()).ok(),
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
                _ => return None,
            }
        }
    }
}

enum Claimed {
    Ok(String, String),
    Gone,
    TooMany,
}

/// Mag dit adres een kamer maken? Telt alleen mee als het mag: een weigering verbruikt niets.
fn new_room(s: &mut State, limits: &Limits, ip: IpAddr) -> bool {
    let mine = s.rooms.values().filter(|r| r.ip == ip).count();
    if s.rooms.len() >= limits.rooms || mine >= limits.rooms_per_ip {
        return false;
    }
    let wide = wide(ip);
    let fits = room_left(s.new_rooms.entry(ip).or_default(), limits.new_rooms_per_ip_per_min)
        && room_left(s.new_rooms_wide.entry(wide).or_default(), limits.new_rooms_per_wide_per_min)
        && room_left(&mut s.created, limits.new_rooms_per_min);
    if fits {
        let now = Instant::now();
        s.new_rooms.entry(ip).or_default().push_back(now);
        s.new_rooms_wide.entry(wide).or_default().push_back(now);
        s.created.push_back(now);
    }
    fits
}

fn room(token: &str, ip: IpAddr, host: (u64, mpsc::UnboundedSender<String>)) -> Room {
    Room { token: token.to_string(), ip, host: Some(host), host_gone_at: None, pending: HashMap::new(), pipes: 0, joined: false, closed: watch::channel(false).0 }
}

async fn host(mut ws: Ws, ip: IpAddr, relay: Arc<Relay>) {
    let limits = relay.config.limits.clone();
    let Some(hello) = first_json(&mut ws, limits.first_message_within).await else { return };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let me = NEXT_HOST.fetch_add(1, Ordering::SeqCst);
    // Een nieuwe kamer, terug in de eigen kamer, of (na een herstart) de eigen kamer opnieuw met het token.
    let claimed = {
        let Ok(mut s) = relay.state.lock() else { return };
        let asked = hello.get("room").and_then(|v| v.as_str()).unwrap_or_default().to_string();
        let token = hello.get("token").and_then(|v| v.as_str()).unwrap_or_default().to_string();
        if hello.get("new").and_then(|v| v.as_bool()) == Some(true) {
            if !new_room(&mut s, &limits, ip) {
                Claimed::TooMany
            } else {
                let mut token = random_from(b"0123456789abcdef", 32);
                while s.rooms.contains_key(&room_for(&token)) {
                    token = random_from(b"0123456789abcdef", 32);
                }
                let name = room_for(&token);
                s.rooms.insert(name.clone(), room(&token, ip, (me, tx)));
                Claimed::Ok(name, token)
            }
        } else if let Some(r) = s.rooms.get_mut(&asked) {
            if !token.is_empty() && same(&r.token, &token) {
                // Een oude verbinding die nog half leeft, wordt zo vervangen.
                r.host = Some((me, tx));
                r.host_gone_at = None;
                r.ip = ip;
                Claimed::Ok(asked, token)
            } else {
                Claimed::Gone
            }
        } else if hello.get("claim").and_then(|v| v.as_bool()) == Some(true) && valid_token(&token) && room_for(&token) == asked {
            if new_room(&mut s, &limits, ip) {
                s.rooms.insert(asked.clone(), room(&token, ip, (me, tx)));
                Claimed::Ok(asked, token)
            } else {
                Claimed::TooMany
            }
        } else {
            Claimed::Gone
        }
    };
    let (room, token) = match claimed {
        Claimed::Ok(r, t) => (r, t),
        Claimed::Gone => return close(ws, CLOSE_GONE, "kamer weg").await,
        Claimed::TooMany => return close(ws, CLOSE_TOO_MANY, "te veel kamers").await,
    };
    let reply = serde_json::json!({ "room": room, "token": token }).to_string();
    if !send(&mut ws, Message::text(reply)).await {
        return gone(&relay, &room, me);
    }
    let mut ping = tokio::time::interval(Duration::from_secs(20));
    let mut heard = Instant::now();
    loop {
        tokio::select! {
            notice = rx.recv() => match notice {
                Some(n) => if !send(&mut ws, Message::text(n)).await { break },
                // Vervangen door een nieuwere verbinding van dezelfde gastheer.
                None => return finish(ws, None).await,
            },
            m = ws.next() => match m {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                // Stopt met delen: de kamer en zijn lijnen meteen dicht.
                Some(Ok(Message::Text(t))) if serde_json::from_str::<serde_json::Value>(t.as_str()).ok().and_then(|v| v.get("bye").and_then(|b| b.as_bool())) == Some(true) => {
                    if let Ok(mut s) = relay.state.lock() {
                        if s.rooms.get(&room).is_some_and(|r| r.host.as_ref().is_some_and(|(n, _)| *n == me)) {
                            if let Some(r) = s.rooms.remove(&room) {
                                let _ = r.closed.send(true);
                            }
                        }
                    }
                    return finish(ws, None).await;
                }
                Some(Ok(_)) => heard = Instant::now(),
            },
            _ = ping.tick() => {
                if heard.elapsed() > Duration::from_secs(60) || !send(&mut ws, Message::Ping(Vec::new().into())).await {
                    break;
                }
            }
        }
    }
    gone(&relay, &room, me);
    // Ook als de app zelf sloot: zijn sluitframe krijgt nog antwoord, pas daarna gaat de verbinding dicht.
    finish(ws, None).await;
}

/// Wie deelt is weg: de kamer blijft nog even, voor als hij terugkomt. Is hij intussen al met een nieuwe
/// verbinding terug, dan blijft die staan.
fn gone(relay: &Relay, room: &str, me: u64) {
    if let Ok(mut s) = relay.state.lock() {
        if let Some(r) = s.rooms.get_mut(room) {
            if r.host.as_ref().is_some_and(|(n, _)| *n == me) {
                r.host = None;
                r.host_gone_at = Some(Instant::now());
            }
        }
    }
}

async fn join(mut ws: Ws, room: String, relay: Arc<Relay>) {
    let limits = relay.config.limits.clone();
    let id = random_from(b"0123456789abcdef", 16);
    let (tx, rx) = oneshot::channel::<(Ws, Seat)>();
    let told = {
        let Ok(mut s) = relay.state.lock() else { return };
        match s.rooms.get_mut(&room) {
            Some(r) if r.pending.len() < limits.pending_per_room && r.pipes < limits.pipes_per_room => match &r.host {
                Some((_, h)) => {
                    r.pending.insert(id.clone(), tx);
                    h.send(serde_json::json!({ "incoming": id }).to_string()).is_ok().then(|| r.closed.subscribe())
                }
                None => None,
            },
            _ => None,
        }
    };
    let Some(mut closed) = told else {
        forget(&relay, &room, &id);
        return close(ws, CLOSE_NO_ACCEPT, "wie deelt is niet bereikbaar").await;
    };
    // Wachten op wie deelt; wat de deelnemer intussen stuurt (zijn handdruk) bewaren.
    let mut early: Vec<Message> = Vec::new();
    let mut early_bytes = 0usize;
    let mut overflow = false;
    let deadline = tokio::time::sleep(limits.accept_within);
    tokio::pin!(deadline);
    tokio::pin!(rx);
    let other = loop {
        tokio::select! {
            _ = &mut deadline => break None,
            got = &mut rx => break Some(got.ok()),
            m = ws.next() => match m {
                Some(Ok(Message::Binary(b))) => {
                    early_bytes += b.len();
                    if early_bytes > limits.buffer_before_accept { overflow = true; break None }
                    early.push(Message::Binary(b));
                }
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                _ => {
                    forget(&relay, &room, &id);
                    // De deelnemer is weg: een lijn die hem op de valreep aannam hoort dat, en de deelnemer krijgt
                    // nog antwoord op zijn sluitframe. Allebei tegelijk.
                    match rx.try_recv() {
                        Ok((late, _)) => {
                            tokio::join!(close(late, CLOSE_GONE, "deelnemer weg"), finish(ws, None));
                        }
                        Err(_) => finish(ws, None).await,
                    }
                    return;
                }
            }
        }
    };
    forget(&relay, &room, &id);
    // Op de valreep aangenomen (tussen de deadline en het vergeten): die lijn telt gewoon, tenzij de deelnemer al
    // te veel had gestuurd.
    let other = match other {
        Some(got) => got,
        None => match rx.try_recv() {
            Ok(late) if !overflow => Some(late),
            Ok((late, seat)) => {
                // Op de achtergrond: `close` wacht tot 3 s op het antwoord, en de 4408 hieronder mag daar niet op
                // wachten (de app geeft het na 8 s op). De plaats telt mee tot de verbinding echt dicht is.
                tokio::spawn(async move {
                    close(late, CLOSE_GONE, "deelnemer weg").await;
                    drop(seat);
                });
                None
            }
            Err(_) => None,
        },
    };
    let Some((mut other, seat)) = other else { return close(ws, CLOSE_NO_ACCEPT, "niet aangenomen").await };
    for m in early {
        if !send(&mut other, m).await {
            return;
        }
    }
    if let Ok(mut s) = relay.state.lock() {
        if let Some(r) = s.rooms.get_mut(&room) {
            r.pipes += 1;
            r.joined = true;
        }
    }
    // De plaats van de kant die opnam blijft bezet zolang de lijn loopt.
    let _seat = seat;
    if !*closed.borrow_and_update() {
        splice(ws, other, limits.idle, closed).await;
    }
    if let Ok(mut s) = relay.state.lock() {
        if let Some(r) = s.rooms.get_mut(&room) {
            r.pipes = r.pipes.saturating_sub(1);
        }
    }
}

fn forget(relay: &Relay, room: &str, id: &str) {
    if let Ok(mut s) = relay.state.lock() {
        if let Some(r) = s.rooms.get_mut(room) {
            r.pending.remove(id);
        }
    }
}

async fn accept(mut ws: Ws, seat: Seat, room: String, id: String, relay: Arc<Relay>) {
    let limits = relay.config.limits.clone();
    let token = first_json(&mut ws, limits.first_message_within).await.and_then(|v| v.get("token").and_then(|t| t.as_str()).map(str::to_string));
    let waiting = {
        let Ok(mut s) = relay.state.lock() else { return };
        match s.rooms.get_mut(&room) {
            Some(r) if token.as_deref().is_some_and(|t| same(t, &r.token)) => r.pending.remove(&id),
            _ => None,
        }
    };
    match waiting {
        Some(tx) => {
            if let Err((ws, _)) = tx.send((ws, seat)) {
                close(ws, CLOSE_GONE, "deelnemer weg").await;
            }
        }
        None => close(ws, CLOSE_REFUSED, "geweigerd").await,
    }
}

/// Geeft binaire berichten tussen twee verbindingen door tot een van beide stopt, er te lang niets gebeurt of
/// de kamer dichtgaat.
async fn splice(a: Ws, b: Ws, idle: Duration, mut closed: watch::Receiver<bool>) {
    let (mut a_out, mut a_in) = a.split();
    let (mut b_out, mut b_in) = b.split();
    loop {
        let step = tokio::time::timeout(idle, async {
            tokio::select! {
                _ = closed.changed() => false,
                m = a_in.next() => match m {
                    Some(Ok(Message::Binary(d))) => matches!(tokio::time::timeout(FORWARD_WITHIN, b_out.send(Message::Binary(d))).await, Ok(Ok(()))),
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => true,
                    _ => false,
                },
                m = b_in.next() => match m {
                    Some(Ok(Message::Binary(d))) => matches!(tokio::time::timeout(FORWARD_WITHIN, a_out.send(Message::Binary(d))).await, Ok(Ok(()))),
                    Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => true,
                    _ => false,
                },
            }
        })
        .await;
        if step != Ok(true) {
            break;
        }
    }
    // Beide kanten tegelijk netjes dicht (zie `finish`). Lokaal hoort de ene kant het meteen als de andere sloot;
    // achter Render niet (daar pas na de volgende mislukte doorgifte of na ongeveer 30 s).
    if let (Ok(a), Ok(b)) = (a_in.reunite(a_out), b_in.reunite(b_out)) {
        tokio::join!(finish(a, None), finish(b, None));
    }
}
