# Het doorgeefluik van LED Designer als container. TLS (wss://) doet de hostingpartij ervoor; de container
# spreekt gewoon HTTP/WebSocket op $PORT. Zie docs/DOORGEEFLUIK.md.
#
# Bouwen en draaien op dezelfde Debian (bookworm): `rust:1-slim` zonder versie kan op een nieuwere Debian
# zitten, en dan vraagt het programma een glibc die het draai-image niet heeft ("GLIBC_2.xx not found").
FROM rust:1-slim-bookworm AS bouw
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bin doorgeefluik

FROM debian:bookworm-slim
COPY --from=bouw /src/target/release/doorgeefluik /usr/local/bin/doorgeefluik
USER nobody
ENV PORT=8080
EXPOSE 8080
CMD ["doorgeefluik"]
