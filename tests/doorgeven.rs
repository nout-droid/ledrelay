use std::time::Duration;

use doorgeefluik::{spawn_local, Config, Limits, CLOSE_GONE, CLOSE_NO_ACCEPT};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::{Error, Message};

type Client = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn fast() -> Config {
    Config {
        limits: Limits { accept_within: Duration::from_millis(400), grace: Duration::from_millis(300), grace_unused: Duration::from_millis(300), first_message_within: Duration::from_millis(500), ..Default::default() },
        ip_header: None,
    }
}

async fn open(base: &str, path: &str) -> Result<Client, Error> {
    tokio_tungstenite::connect_async(format!("{base}{path}")).await.map(|(ws, _)| ws)
}

async fn text(ws: &mut Client) -> serde_json::Value {
    loop {
        match tokio::time::timeout(Duration::from_secs(3), ws.next()).await.expect("op tijd") {
            Some(Ok(Message::Text(t))) => return serde_json::from_str(t.as_str()).unwrap(),
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            other => panic!("geen tekst: {other:?}"),
        }
    }
}

async fn binary(ws: &mut Client) -> Vec<u8> {
    loop {
        match tokio::time::timeout(Duration::from_secs(3), ws.next()).await.expect("op tijd") {
            Some(Ok(Message::Binary(b))) => return b.to_vec(),
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            other => panic!("geen bytes: {other:?}"),
        }
    }
}

async fn closed_with(ws: &mut Client) -> Option<u16> {
    loop {
        match tokio::time::timeout(Duration::from_secs(3), ws.next()).await.expect("op tijd") {
            Some(Ok(Message::Close(f))) => return f.map(|f| u16::from(f.code)),
            Some(Ok(_)) => continue,
            _ => return None,
        }
    }
}

async fn new_room(base: &str) -> (Client, String, String) {
    let mut host = open(base, "/v1/host").await.unwrap();
    host.send(Message::text(r#"{"new":true}"#)).await.unwrap();
    let r = text(&mut host).await;
    (host, r["room"].as_str().unwrap().to_string(), r["token"].as_str().unwrap().to_string())
}

#[tokio::test]
async fn een_kamer_en_een_deelnemer_bytes_heen_en_weer() {
    let (addr, _) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    let (mut host, room, token) = new_room(&base).await;
    assert_eq!(room.len(), 10);
    assert_eq!(token.len(), 32);

    let mut joiner = open(&base, &format!("/v1/join/{room}")).await.unwrap();
    // De deelnemer stuurt meteen zijn handdruk, nog voor hij aangenomen is: die mag niet verloren gaan.
    joiner.send(Message::binary(b"hallo".to_vec())).await.unwrap();
    let incoming = text(&mut host).await;
    let id = incoming["incoming"].as_str().unwrap().to_string();
    let mut taken = open(&base, &format!("/v1/accept/{room}/{id}")).await.unwrap();
    taken.send(Message::text(serde_json::json!({ "token": token }).to_string())).await.unwrap();
    assert_eq!(binary(&mut taken).await, b"hallo");
    taken.send(Message::binary(vec![7u8; 70_000])).await.unwrap();
    assert_eq!(binary(&mut joiner).await, vec![7u8; 70_000]);
    joiner.send(Message::binary(b"terug".to_vec())).await.unwrap();
    assert_eq!(binary(&mut taken).await, b"terug");
    // Dicht aan de ene kant is dicht aan de andere.
    joiner.close(None).await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match taken.next().await {
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                _ => {}
            }
        }
    })
    .await
    .is_ok());
}

#[tokio::test]
async fn een_onbekende_kamer_hoort_dat_al_bij_het_opbellen() {
    let (addr, _) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    match open(&base, "/v1/join/ABCDEFGHJK").await {
        Err(Error::Http(r)) => assert_eq!(r.status().as_u16(), 404),
        other => panic!("verwacht 404, kreeg {other:?}", other = other.map(|_| ())),
    }
    // Een pad dat niet bestaat, of een kamer met verkeerde tekens, ook.
    assert!(matches!(open(&base, "/v1/join/abc").await, Err(Error::Http(_))));
    assert!(matches!(open(&base, "/").await, Err(Error::Http(_))));
}

#[tokio::test]
async fn zonder_het_token_neemt_niemand_een_deelnemer_aan() {
    let (addr, _) = spawn_local(fast()).await.unwrap();
    let base = format!("ws://{addr}");
    let (mut host, room, _token) = new_room(&base).await;
    let mut joiner = open(&base, &format!("/v1/join/{room}")).await.unwrap();
    let id = text(&mut host).await["incoming"].as_str().unwrap().to_string();
    let mut thief = open(&base, &format!("/v1/accept/{room}/{id}")).await.unwrap();
    thief.send(Message::text(r#"{"token":"00000000000000000000000000000000"}"#)).await.unwrap();
    assert_eq!(closed_with(&mut thief).await, Some(doorgeefluik::CLOSE_REFUSED));
    // De deelnemer wacht vergeefs en hoort waarom.
    assert_eq!(closed_with(&mut joiner).await, Some(CLOSE_NO_ACCEPT));
}

#[tokio::test]
async fn na_een_hapering_terug_in_de_eigen_kamer_en_daarna_is_hij_weg() {
    let (addr, relay) = spawn_local(fast()).await.unwrap();
    let base = format!("ws://{addr}");
    let (host, room, token) = new_room(&base).await;
    drop(host);
    tokio::time::sleep(Duration::from_millis(100)).await;
    // Met het token terug in dezelfde kamer.
    let mut back = open(&base, "/v1/host").await.unwrap();
    back.send(Message::text(serde_json::json!({ "room": room, "token": token }).to_string())).await.unwrap();
    assert_eq!(text(&mut back).await["room"].as_str(), Some(room.as_str()));
    // Met een verkeerd token niet.
    let mut other = open(&base, "/v1/host").await.unwrap();
    other.send(Message::text(serde_json::json!({ "room": room, "token": "x" }).to_string())).await.unwrap();
    assert_eq!(closed_with(&mut other).await, Some(CLOSE_GONE));
    // Weg en niet terug: na de wachttijd is de kamer opgeruimd en kent niemand hem meer.
    drop(back);
    tokio::time::sleep(Duration::from_millis(11_000)).await;
    assert_eq!(relay.rooms(), 0);
    assert!(matches!(open(&base, &format!("/v1/join/{room}")).await, Err(Error::Http(r)) if r.status().as_u16() == 404));
}

#[tokio::test]
async fn een_adres_maakt_niet_eindeloos_kamers() {
    let (addr, _) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    let mut kept = Vec::new();
    for _ in 0..8 {
        kept.push(new_room(&base).await);
    }
    let mut fifth = open(&base, "/v1/host").await.unwrap();
    fifth.send(Message::text(r#"{"new":true}"#)).await.unwrap();
    assert_eq!(closed_with(&mut fifth).await, Some(4429));
}

#[tokio::test]
async fn wie_te_vaak_belt_wordt_geweigerd() {
    let mut cfg = Config::default();
    cfg.limits.joins_per_ip_per_min = 3;
    let (addr, _) = spawn_local(cfg).await.unwrap();
    let base = format!("ws://{addr}");
    let (_host, room, _) = new_room(&base).await;
    for _ in 0..3 {
        let _ = open(&base, &format!("/v1/join/{room}")).await.unwrap();
    }
    assert!(matches!(open(&base, &format!("/v1/join/{room}")).await, Err(Error::Http(r)) if r.status().as_u16() == 429));
}

#[tokio::test]
async fn wie_stopt_met_delen_ruimt_de_kamer_meteen_op() {
    let (addr, relay) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    let (mut host, room, _) = new_room(&base).await;
    assert_eq!(relay.rooms(), 1);
    host.send(Message::text(r#"{"bye":true}"#)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(relay.rooms(), 0);
    assert!(matches!(open(&base, &format!("/v1/join/{room}")).await, Err(Error::Http(r)) if r.status().as_u16() == 404));
}

#[tokio::test]
async fn wie_belt_en_niets_zegt_wordt_opgehangen() {
    let mut cfg = Config::default();
    cfg.limits.handshake_within = Duration::from_millis(300);
    cfg.limits.first_bytes_within = Duration::from_millis(300);
    cfg.limits.connections = 2;
    let (addr, _) = spawn_local(cfg).await.unwrap();
    // Twee stille verbindingen vullen de plaatsen; na de tijdslimiet zijn ze weg en komt een echte er weer in.
    let a = tokio::net::TcpStream::connect(addr).await.unwrap();
    let b = tokio::net::TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(open(&format!("ws://{addr}"), "/v1/host").await.is_err());
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(open(&format!("ws://{addr}"), "/v1/host").await.is_ok());
    drop((a, b));
}

#[tokio::test]
async fn een_kamer_terugeisen_kan_alleen_met_het_eigen_token() {
    use doorgeefluik::room_for;
    let (addr, relay) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    // Na een herstart kent het doorgeefluik de kamer niet meer: wie deelt eist hem terug met zijn token.
    let token = "0123456789abcdef0123456789abcdef";
    let room = room_for(token);
    let mut back = open(&base, "/v1/host").await.unwrap();
    back.send(Message::text(serde_json::json!({ "room": room, "token": token, "claim": true }).to_string())).await.unwrap();
    let r = text(&mut back).await;
    assert_eq!((r["room"].as_str(), r["token"].as_str()), (Some(room.as_str()), Some(token)));
    assert_eq!(relay.rooms(), 1);
    // Een ander token voor dezelfde kamer: nee, ook niet als de kamer vrij is.
    for (asked, token) in [(room.clone(), "ffffffffffffffffffffffffffffffff"), ("ABCDEFGHJK".to_string(), token), ("ABCDEFGHJK".to_string(), "kort")] {
        let mut other = open(&base, "/v1/host").await.unwrap();
        other.send(Message::text(serde_json::json!({ "room": asked, "token": token, "claim": true }).to_string())).await.unwrap();
        assert_eq!(closed_with(&mut other).await, Some(CLOSE_GONE), "{asked} {token}");
    }
    // Zonder "claim" maakt terugkomen geen kamer.
    let free = "fedcba9876543210fedcba9876543210";
    let mut plain = open(&base, "/v1/host").await.unwrap();
    plain.send(Message::text(serde_json::json!({ "room": room_for(free), "token": free }).to_string())).await.unwrap();
    assert_eq!(closed_with(&mut plain).await, Some(CLOSE_GONE));
    assert_eq!(relay.rooms(), 1);
    // Een nieuwe kamer volgt ook uit zijn token.
    let (_h, room2, token2) = new_room(&base).await;
    assert_eq!(room_for(&token2), room2);
}

#[tokio::test]
async fn gezond_zegt_ok_en_hangt_op() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (addr, _) = spawn_local(Config::default()).await.unwrap();
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(b"GET /gezond HTTP/1.1\r\nHost: x\r\n\r\n").await.unwrap();
    let mut got = String::new();
    tokio::time::timeout(Duration::from_secs(3), s.read_to_string(&mut got)).await.unwrap().unwrap();
    assert!(got.starts_with("HTTP/1.1 200") && got.ends_with("ok"), "{got}");
    // Een WebSocket gaat gewoon door.
    assert!(new_room(&format!("ws://{addr}")).await.1.len() == 10);
}

#[tokio::test]
async fn stoppen_met_delen_sluit_ook_de_lijnen_die_nog_lopen() {
    let (addr, _) = spawn_local(Config::default()).await.unwrap();
    let base = format!("ws://{addr}");
    let (mut host, room, token) = new_room(&base).await;
    let mut joiner = open(&base, &format!("/v1/join/{room}")).await.unwrap();
    let id = text(&mut host).await["incoming"].as_str().unwrap().to_string();
    let mut taken = open(&base, &format!("/v1/accept/{room}/{id}")).await.unwrap();
    taken.send(Message::text(serde_json::json!({ "token": token }).to_string())).await.unwrap();
    joiner.send(Message::binary(b"x".to_vec())).await.unwrap();
    assert_eq!(binary(&mut taken).await, b"x");
    host.send(Message::text(r#"{"bye":true}"#)).await.unwrap();
    // Beide kanten van de lijn gaan dicht.
    for ws in [&mut joiner, &mut taken] {
        let ended = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        })
        .await;
        assert!(ended.is_ok());
    }
}

#[tokio::test]
async fn zoeken_naar_kamers_telt_mee() {
    let mut cfg = Config::default();
    cfg.limits.joins_per_ip_per_min = 5;
    let (addr, _) = spawn_local(cfg).await.unwrap();
    let base = format!("ws://{addr}");
    let mut statuses = Vec::new();
    for _ in 0..7 {
        match open(&base, "/v1/join/ABCDEFGHJK").await {
            Err(Error::Http(r)) => statuses.push(r.status().as_u16()),
            other => panic!("verwacht een weigering, kreeg {:?}", other.map(|_| ())),
        }
    }
    assert_eq!(statuses, vec![404, 404, 404, 404, 404, 429, 429]);
}

#[tokio::test]
async fn een_adres_houdt_niet_alle_plaatsen_bezet() {
    let mut cfg = Config::default();
    cfg.limits.calling_per_ip = 3;
    let (addr, _) = spawn_local(cfg).await.unwrap();
    // Drie stille verbindingen vullen de plaatsen van dit adres; de vierde gaat meteen dicht.
    let quiet: Vec<_> = futures_util::future::join_all((0..3).map(|_| tokio::net::TcpStream::connect(addr))).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(open(&format!("ws://{addr}"), "/v1/host").await.is_err());
    drop(quiet);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(open(&format!("ws://{addr}"), "/v1/host").await.is_ok());
}

#[test]
fn ipv6_telt_per_64_en_ipv4_zoals_het_is() {
    use doorgeefluik::bucket;
    use std::net::IpAddr;
    let a: IpAddr = "2001:db8:1:2:aaaa::1".parse().unwrap();
    let b: IpAddr = "2001:db8:1:2:bbbb::9".parse().unwrap();
    let c: IpAddr = "2001:db8:1:3::1".parse().unwrap();
    assert_eq!(bucket(a), bucket(b));
    assert_ne!(bucket(a), bucket(c));
    let v4: IpAddr = "203.0.113.7".parse().unwrap();
    assert_eq!(bucket(v4), v4);
    assert_eq!(bucket("::ffff:203.0.113.7".parse().unwrap()), v4);
}

#[test]
fn wie_deelt_hoort_het_eerder_dan_de_handdruk_van_de_app_opgeeft() {
    // De app geeft een handdruk na 8 s op; het doorgeefluik moet daarvoor al zeggen dat er niet is opgenomen.
    assert!(Limits::default().accept_within < Duration::from_secs(8));
}

#[test]
fn ipv6_kamers_tellen_ook_per_48() {
    use doorgeefluik::wide;
    use std::net::IpAddr;
    let a: IpAddr = "2001:db8:1:200::1".parse().unwrap();
    let b: IpAddr = "2001:db8:1:2ff::1".parse().unwrap();
    let c: IpAddr = "2001:db8:2::1".parse().unwrap();
    assert_eq!(wide(a), wide(b));
    assert_ne!(wide(a), wide(c));
}

#[test]
fn het_adres_komt_uit_de_laatste_waarde_die_de_proxy_zette() {
    use doorgeefluik::caller;
    use std::net::IpAddr;
    use tokio_tungstenite::tungstenite::handshake::server::Request;
    let proxy: IpAddr = "10.0.0.1".parse().unwrap();
    let ask = |lines: &[&str]| {
        let mut r = Request::builder().uri("/v1/host");
        for l in lines {
            r = r.header("x-forwarded-for", *l);
        }
        caller(&r.body(()).unwrap(), Some("x-forwarded-for"), proxy)
    };
    let real: IpAddr = "203.0.113.7".parse().unwrap();
    // De beller stuurt zelf een kop mee; de proxy voegt er een regel of een waarde achter.
    assert_eq!(ask(&["198.51.100.1", "203.0.113.7"]), real);
    assert_eq!(ask(&["198.51.100.1, 203.0.113.7"]), real);
    assert_eq!(ask(&["203.0.113.7:51234"]), real);
    // Onleesbaar of geen kop: het adres van de verbinding.
    assert_eq!(ask(&["onzin"]), proxy);
    assert_eq!(ask(&[]), proxy);
}

#[tokio::test]
async fn een_hele_ipv6_reeks_maakt_niet_eindeloos_kamers() {
    let mut cfg = Config::default();
    cfg.limits.new_rooms_per_wide_per_min = 3;
    cfg.ip_header = Some("x-test-ip".to_string());
    let (addr, _) = spawn_local(cfg).await.unwrap();
    let mut made = 0;
    // Elke poging vanaf een andere /64 in dezelfde /48.
    for i in 0..6 {
        let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(format!("ws://{addr}/v1/host")).unwrap();
        req.headers_mut().insert("x-test-ip", format!("2001:db8:1:{i:x}::1").parse().unwrap());
        let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();
        ws.send(Message::text(r#"{"new":true}"#)).await.unwrap();
        if let Some(Ok(Message::Text(_))) = ws.next().await {
            made += 1;
        }
    }
    assert_eq!(made, 3);
}
