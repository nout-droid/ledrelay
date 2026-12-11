//! Het doorgeefluik als programma. Omgeving:
//! - `PORT`: de poort (standaard 8080; 0 = een vrije poort, die dan in de eerste regel staat). TLS (wss://)
//!   doet de hostingpartij ervoor.
//! - `DOORGEEFLUIK_ADRES`: waarop het luistert (standaard 0.0.0.0; de zelftest gebruikt 127.0.0.1).
//! - `DOORGEEFLUIK_IP_HEADER`: achter een proxy de kop met het echte adres, bijvoorbeeld `fly-client-ip`.
//!   Alleen zetten als die proxy de kop zelf zet en een meegestuurde kop vervangt.

use std::net::{IpAddr, SocketAddr};

#[tokio::main]
async fn main() {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8080);
    let host: IpAddr = std::env::var("DOORGEEFLUIK_ADRES").ok().and_then(|a| a.trim().parse().ok()).unwrap_or(IpAddr::from([0, 0, 0, 0]));
    let ip_header = std::env::var("DOORGEEFLUIK_IP_HEADER").ok().filter(|h| !h.trim().is_empty()).map(|h| h.trim().to_ascii_lowercase());
    let listener = tokio::net::TcpListener::bind(SocketAddr::new(host, port)).await.expect("poort");
    let addr = listener.local_addr().expect("adres");
    println!("doorgeefluik {} luistert op {addr}", env!("CARGO_PKG_VERSION"));
    let relay = doorgeefluik::Relay::new(doorgeefluik::Config { ip_header, ..Default::default() });
    doorgeefluik::serve(listener, relay).await;
}
