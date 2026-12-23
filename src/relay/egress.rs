//! High-performance RTMP and RTMPS (TLS) egress publisher worker.
//!
//! Each target (Kick, YouTube) runs independently on Tokio:
//! - Full TLS support via `tokio-rustls` + `webpki-roots` (required for Kick RTMPS).
//! - 64 KiB `BufWriter` with micro-batch flushing (`try_recv` burst draining) to
//!   minimize syscalls without adding frame buffering latency.
//! - Automatic injection of cached `onMetaData` + video/audio sequence headers so
//!   reconnects and mid-stream target toggles start cleanly on the next keyframe.
//! - Exponential backoff reconnection isolated per target.

use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ClientSession, ClientSessionConfig, ClientSessionEvent, ClientSessionResult, PublishRequestType,
};
use rml_rtmp::time::RtmpTimestamp;
use rustls::pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::config::{ParsedRtmpUrl, PerfConfig, TargetConfig};

use super::{LogLevel, MediaPacket, SharedState, TargetId, TargetStatus, tune_tcp_socket};

/// Unified plain TCP (`rtmp://`) and TLS (`rtmps://`) async transport.
enum Transport {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Transport {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Transport::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Transport::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Transport::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Plain(s) => Pin::new(s).poll_flush(cx),
            Transport::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Transport::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub async fn run_target_worker(
    id: TargetId,
    target: TargetConfig,
    perf: PerfConfig,
    shared: Arc<SharedState>,
    mut pkt_rx: mpsc::Receiver<MediaPacket>,
    mut stop_rx: watch::Receiver<bool>,
    overflowed: Arc<AtomicBool>,
) {
    let parsed = match ParsedRtmpUrl::parse(&target.server_url) {
        Ok(p) => p,
        Err(e) => {
            shared.log(LogLevel::Error, id.name(), format!("Invalid URL: {e}"));
            shared.set_target_status(id, TargetStatus::Error(e.clone()), Some(e));
            return;
        }
    };

    let stream_key = target.stream_key.trim().to_owned();
    // Consecutive failures since the last healthy session. Reset after a session
    // reaches LIVE so backoff always starts from the configured base delay again.
    let mut consecutive_failures: u32 = 0;

    loop {
        if *stop_rx.borrow() {
            break;
        }
        if pkt_rx.is_closed() {
            break;
        }

        if consecutive_failures == 0 {
            shared.set_target_status(id, TargetStatus::Connecting, None);
            shared.log(
                LogLevel::Info,
                id.name(),
                format!(
                    "Connecting to {} ({})",
                    parsed.tc_url,
                    if parsed.use_tls { "RTMPS/TLS" } else { "RTMP" }
                ),
            );
        } else {
            shared.set_target_status(
                id,
                TargetStatus::Reconnecting {
                    attempt: consecutive_failures,
                },
                None,
            );
        }

        // Drain stale packets queued during disconnect so we start fresh on reconnect.
        while pkt_rx.try_recv().is_ok() {}

        let session_result = run_single_session(
            id,
            &parsed,
            &stream_key,
            &perf,
            &shared,
            &mut pkt_rx,
            &mut stop_rx,
            &overflowed,
            &mut consecutive_failures,
        )
        .await;

        if *stop_rx.borrow() {
            shared.log(LogLevel::Info, id.name(), "Stopped relaying");
            break;
        }

        match session_result {
            Ok(_) => {
                shared.log(LogLevel::Warn, id.name(), "Remote server closed connection");
                consecutive_failures = consecutive_failures.saturating_add(1);
                shared.set_target_status(
                    id,
                    TargetStatus::Reconnecting {
                        attempt: consecutive_failures,
                    },
                    None,
                );
            }
            Err(err) => {
                shared.log(LogLevel::Error, id.name(), &err);
                consecutive_failures = consecutive_failures.saturating_add(1);
                shared.set_target_status(
                    id,
                    TargetStatus::Reconnecting {
                        attempt: consecutive_failures,
                    },
                    Some(err),
                );
            }
        }

        // Telemetry counts every reconnect for the lifetime of the target.
        let _ = shared.inc_reconnect(id);
        let backoff_ms = perf
            .reconnect_delay_ms
            .saturating_mul(1u64 << consecutive_failures.saturating_sub(1).min(4))
            .min(15_000);
        shared.log(
            LogLevel::Warn,
            id.name(),
            format!(
                "Reconnecting in {:.1}s (attempt #{consecutive_failures})",
                backoff_ms as f64 / 1000.0
            ),
        );

        tokio::select! {
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() {
                    break;
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
        }
    }
}

async fn connect_transport(
    parsed: &ParsedRtmpUrl,
    perf: &PerfConfig,
    shared: &SharedState,
) -> Result<Transport, String> {
    let tcp = tokio::time::timeout(
        Duration::from_secs(10),
        TcpStream::connect(parsed.socket_addr()),
    )
    .await
    .map_err(|_| format!("TCP connect timed out ({})", parsed.socket_addr()))?
    .map_err(|e| format!("TCP connect failed ({}): {e}", parsed.socket_addr()))?;

    tune_tcp_socket(&tcp, perf.socket_buffer_kb);

    if parsed.use_tls {
        // DNS names go through SNI validation; IP literals are passed as an IP
        // ServerName (rustls accepts them for IP-SAN certificates).
        let server_name = match ServerName::try_from(parsed.host.clone()) {
            Ok(name) => name,
            Err(_) => {
                let ip: IpAddr = parsed
                    .host
                    .trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse()
                    .map_err(|_| format!("Invalid TLS SNI hostname '{}'", parsed.host))?;
                ServerName::IpAddress(ip.into())
            }
        };
        let connector = TlsConnector::from(Arc::clone(&shared.tls_config));
        let tls =
            tokio::time::timeout(Duration::from_secs(10), connector.connect(server_name, tcp))
                .await
                .map_err(|_| "TLS handshake timed out".to_owned())?
                .map_err(|e| format!("TLS handshake failed: {e}"))?;
        Ok(Transport::Tls(Box::new(tls)))
    } else {
        Ok(Transport::Plain(tcp))
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_session(
    id: TargetId,
    parsed: &ParsedRtmpUrl,
    stream_key: &str,
    perf: &PerfConfig,
    shared: &Arc<SharedState>,
    pkt_rx: &mut mpsc::Receiver<MediaPacket>,
    stop_rx: &mut watch::Receiver<bool>,
    overflowed: &AtomicBool,
    consecutive_failures: &mut u32,
) -> Result<(), String> {
    let transport = tokio::select! {
        res = stop_rx.changed() => {
            if res.is_err() || *stop_rx.borrow() {
                return Ok(());
            }
            return Err("Interrupted".to_owned());
        }
        res = connect_transport(parsed, perf, shared) => res?,
    };

    let (mut reader, raw_writer) = tokio::io::split(transport);
    let mut writer = BufWriter::with_capacity(64 * 1024, raw_writer);

    // 1. RTMP Client Handshake
    let mut handshake = Handshake::new(PeerType::Client);
    let p0_p1 = handshake
        .generate_outbound_p0_and_p1()
        .map_err(|e| format!("Generate handshake P0/P1: {e:?}"))?;
    writer
        .write_all(&p0_p1)
        .await
        .map_err(|e| format!("Write handshake P0/P1: {e}"))?;
    writer
        .flush()
        .await
        .map_err(|e| format!("Flush handshake P0/P1: {e}"))?;

    let mut read_buf = vec![0u8; 32 * 1024];
    let remaining_after_handshake = loop {
        let n = tokio::select! {
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() { return Ok(()); }
                continue;
            }
            res = tokio::time::timeout(Duration::from_secs(10), reader.read(&mut read_buf)) => {
                match res {
                    Ok(Ok(0)) => return Err("Server closed during RTMP handshake".to_owned()),
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => return Err(format!("Read during RTMP handshake: {e}")),
                    Err(_) => return Err("RTMP handshake timed out".to_owned()),
                }
            }
        };

        match handshake
            .process_bytes(&read_buf[..n])
            .map_err(|e| format!("RTMP handshake error: {e:?}"))?
        {
            HandshakeProcessResult::InProgress { response_bytes } => {
                if !response_bytes.is_empty() {
                    writer
                        .write_all(&response_bytes)
                        .await
                        .map_err(|e| format!("Write handshake step: {e}"))?;
                    writer
                        .flush()
                        .await
                        .map_err(|e| format!("Flush handshake step: {e}"))?;
                }
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                if !response_bytes.is_empty() {
                    writer
                        .write_all(&response_bytes)
                        .await
                        .map_err(|e| format!("Write handshake P2: {e}"))?;
                    writer
                        .flush()
                        .await
                        .map_err(|e| format!("Flush handshake P2: {e}"))?;
                }
                break remaining_bytes;
            }
        }
    };

    // 2. RTMP Client Session: connect -> createStream -> publish
    let mut cfg = ClientSessionConfig::new();
    cfg.chunk_size = 4096;
    cfg.tc_url = Some(parsed.tc_url.clone());

    let (mut session, initial_results) =
        ClientSession::new(cfg).map_err(|e| format!("Init RTMP client session: {e:?}"))?;

    let mut publishing = false;
    handle_client_results(
        initial_results,
        &mut session,
        &mut writer,
        stream_key,
        &mut publishing,
    )
    .await?;

    let connect_res = session
        .request_connection(parsed.app.clone())
        .map_err(|e| format!("Request RTMP connect: {e:?}"))?;
    handle_client_results(
        vec![connect_res],
        &mut session,
        &mut writer,
        stream_key,
        &mut publishing,
    )
    .await?;
    writer
        .flush()
        .await
        .map_err(|e| format!("Flush connect: {e}"))?;

    if !remaining_after_handshake.is_empty() {
        let results = session
            .handle_input(&remaining_after_handshake)
            .map_err(|e| format!("Handle post-handshake input: {e:?}"))?;
        handle_client_results(
            results,
            &mut session,
            &mut writer,
            stream_key,
            &mut publishing,
        )
        .await?;
        writer
            .flush()
            .await
            .map_err(|e| format!("Flush post-handshake: {e}"))?;
    }

    // Wait for PublishRequestAccepted (10s timeout)
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !publishing {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err("Timed out waiting for publish acceptance".to_owned());
        }
        let n = tokio::select! {
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() { return Ok(()); }
                continue;
            }
            res = tokio::time::timeout(deadline - now, reader.read(&mut read_buf)) => {
                match res {
                    Ok(Ok(0)) => return Err("Server rejected or closed before publish".to_owned()),
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => return Err(format!("Read during publish setup: {e}")),
                    Err(_) => return Err("Timed out waiting for publish acceptance".to_owned()),
                }
            }
        };
        let results = session
            .handle_input(&read_buf[..n])
            .map_err(|e| format!("RTMP protocol error: {e:?}"))?;
        handle_client_results(
            results,
            &mut session,
            &mut writer,
            stream_key,
            &mut publishing,
        )
        .await?;
        writer
            .flush()
            .await
            .map_err(|e| format!("Flush setup: {e}"))?;
    }

    shared.set_target_status(id, TargetStatus::Live, None);
    // A healthy session resets the backoff so the next disconnect retries from the
    // configured base delay instead of inheriting failures from earlier attempts.
    *consecutive_failures = 0;
    shared.log(
        LogLevel::Info,
        id.name(),
        format!("LIVE on {}", parsed.tc_url),
    );

    // 3. Inject cached headers immediately so decoders initialize cleanly
    let counters = shared.target_counters(id);
    let cached = shared.headers.read().map(|h| h.clone()).unwrap_or_default();
    if let Some(meta) = cached.metadata
        && let Ok(ClientSessionResult::OutboundResponse(pkt)) = session.publish_metadata(&meta)
    {
        write_counted(&mut writer, &pkt.bytes, &counters).await?;
    }
    if let Some(vseq) = cached.video_seq_header
        && let Ok(ClientSessionResult::OutboundResponse(pkt)) =
            session.publish_video_data(vseq, RtmpTimestamp::new(0), false)
    {
        write_counted(&mut writer, &pkt.bytes, &counters).await?;
    }
    if let Some(aseq) = cached.audio_seq_header
        && let Ok(ClientSessionResult::OutboundResponse(pkt)) =
            session.publish_audio_data(aseq, RtmpTimestamp::new(0), false)
    {
        write_counted(&mut writer, &pkt.bytes, &counters).await?;
    }
    writer
        .flush()
        .await
        .map_err(|e| format!("Flush cached headers: {e}"))?;

    // Drop packets that piled up while the handshake and publish round-trips were
    // in flight, and clear any overflow signalled during connect: the media loop
    // starts on the next keyframe instead of bursting stale frames.
    while pkt_rx.try_recv().is_ok() {}
    overflowed.store(false, Ordering::Relaxed);

    // 4. High-throughput zero-copy media relay loop with micro-batch flushing
    let mut awaiting_first_keyframe = true;
    // First media timestamp of this session; all outgoing timestamps are rebased
    // against it so a reconnect or mid-stream toggle starts near zero.
    let mut timestamp_base: Option<u32> = None;

    loop {
        if overflowed.swap(false, Ordering::Relaxed) {
            return Err("Target queue overflowed; reconnecting to re-sync headers".to_owned());
        }
        tokio::select! {
            biased;

            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() {
                    if let Ok(stop_res) = session.stop_publishing() {
                        for item in stop_res {
                            if let ClientSessionResult::OutboundResponse(pkt) = item {
                                let _ = writer.write_all(&pkt.bytes).await;
                            }
                        }
                        let _ = writer.flush().await;
                    }
                    return Ok(());
                }
            }

            pkt = pkt_rx.recv() => {
                let Some(first) = pkt else {
                    return Ok(());
                };

                let mut wrote_any = send_media_packet(
                    first,
                    &mut session,
                    &mut writer,
                    &counters,
                    &mut awaiting_first_keyframe,
                    &mut timestamp_base,
                )
                .await?;

                // Micro-batch drain up to 16 immediately available packets before flushing.
                for _ in 0..16 {
                    match pkt_rx.try_recv() {
                        Ok(next) => {
                            if send_media_packet(
                                next,
                                &mut session,
                                &mut writer,
                                &counters,
                                &mut awaiting_first_keyframe,
                                &mut timestamp_base,
                            )
                            .await?
                            {
                                wrote_any = true;
                            }
                        }
                        Err(_) => break,
                    }
                }

                if wrote_any {
                    writer.flush().await.map_err(|e| format!("Flush media batch: {e}"))?;
                }
            }

            read_res = reader.read(&mut read_buf) => {
                match read_res {
                    Ok(0) => return Ok(()),
                    Ok(n) => {
                        let results = session
                            .handle_input(&read_buf[..n])
                            .map_err(|e| format!("Server RTMP response error: {e:?}"))?;
                        let mut dummy_pub = true;
                        handle_client_results(
                            results,
                            &mut session,
                            &mut writer,
                            stream_key,
                            &mut dummy_pub,
                        )
                        .await?;
                        writer.flush().await.map_err(|e| format!("Flush server ack: {e}"))?;
                    }
                    Err(e) => return Err(format!("Server socket read error: {e}")),
                }
            }
        }
    }
}

/// Re-bases an RTMP timestamp against the first media timestamp of the session so
/// every new publish session starts near zero (wrapping-safe).
fn rebase_timestamp(timestamp: RtmpTimestamp, base: &mut Option<u32>) -> RtmpTimestamp {
    let base = *base.get_or_insert(timestamp.value);
    RtmpTimestamp::new(timestamp.value.wrapping_sub(base))
}

async fn send_media_packet<W: AsyncWrite + Unpin>(
    packet: MediaPacket,
    session: &mut ClientSession,
    writer: &mut BufWriter<W>,
    counters: &super::AtomicTargetCounters,
    awaiting_first_keyframe: &mut bool,
    timestamp_base: &mut Option<u32>,
) -> Result<bool, String> {
    match packet {
        MediaPacket::Metadata(meta) => {
            if let ClientSessionResult::OutboundResponse(pkt) = session
                .publish_metadata(&meta)
                .map_err(|e| format!("Serialize metadata: {e:?}"))?
            {
                write_counted(writer, &pkt.bytes, counters).await?;
                return Ok(true);
            }
        }
        MediaPacket::Video {
            timestamp,
            data,
            is_keyframe,
            is_seq_header,
        } => {
            if *awaiting_first_keyframe && !is_seq_header {
                if is_keyframe {
                    *awaiting_first_keyframe = false;
                } else {
                    return Ok(false);
                }
            }
            let timestamp = rebase_timestamp(timestamp, timestamp_base);
            if let ClientSessionResult::OutboundResponse(pkt) = session
                .publish_video_data(data, timestamp, !is_keyframe && !is_seq_header)
                .map_err(|e| format!("Serialize video: {e:?}"))?
            {
                write_counted(writer, &pkt.bytes, counters).await?;
                counters.frames_sent.fetch_add(1, Ordering::Relaxed);
                return Ok(true);
            }
        }
        MediaPacket::Audio {
            timestamp,
            data,
            is_seq_header,
        } => {
            if *awaiting_first_keyframe && !is_seq_header {
                return Ok(false);
            }
            let timestamp = rebase_timestamp(timestamp, timestamp_base);
            if let ClientSessionResult::OutboundResponse(pkt) = session
                .publish_audio_data(data, timestamp, !is_seq_header)
                .map_err(|e| format!("Serialize audio: {e:?}"))?
            {
                write_counted(writer, &pkt.bytes, counters).await?;
                counters.frames_sent.fetch_add(1, Ordering::Relaxed);
                return Ok(true);
            }
        }
    }
    Ok(false)
}

async fn write_counted<W: AsyncWrite + Unpin>(
    writer: &mut BufWriter<W>,
    bytes: &[u8],
    counters: &super::AtomicTargetCounters,
) -> Result<(), String> {
    writer
        .write_all(bytes)
        .await
        .map_err(|e| format!("Write RTMP packet: {e}"))?;
    counters
        .bytes_out
        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
    Ok(())
}

async fn handle_client_results<W: AsyncWrite + Unpin>(
    results: Vec<ClientSessionResult>,
    session: &mut ClientSession,
    writer: &mut BufWriter<W>,
    stream_key: &str,
    publishing: &mut bool,
) -> Result<(), String> {
    let mut queue = results;
    let mut idx = 0;

    while idx < queue.len() {
        let item = std::mem::replace(
            &mut queue[idx],
            ClientSessionResult::RaisedEvent(ClientSessionEvent::AcknowledgementReceived {
                bytes_received: 0,
            }),
        );
        idx += 1;

        match item {
            ClientSessionResult::OutboundResponse(packet) => {
                writer
                    .write_all(&packet.bytes)
                    .await
                    .map_err(|e| format!("Write outbound RTMP packet: {e}"))?;
            }
            ClientSessionResult::RaisedEvent(event) => match event {
                ClientSessionEvent::ConnectionRequestAccepted => {
                    let pub_res = session
                        .request_publishing(stream_key.to_owned(), PublishRequestType::Live)
                        .map_err(|e| format!("Request publish: {e:?}"))?;
                    queue.push(pub_res);
                }
                ClientSessionEvent::ConnectionRequestRejected { description } => {
                    return Err(format!("Server rejected connect: {description}"));
                }
                ClientSessionEvent::PublishRequestAccepted => {
                    *publishing = true;
                }
                ClientSessionEvent::UnhandleableOnStatusCode { code }
                    if (code.contains("Failed")
                        || code.contains("Rejected")
                        || code.contains("BadName")) =>
                {
                    return Err(format!("Server rejected stream ({code})"));
                }
                _ => {}
            },
            ClientSessionResult::UnhandleableMessageReceived(_) => {}
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rebases_timestamps_relative_to_the_first_packet() {
        let mut base = None;
        assert_eq!(
            rebase_timestamp(RtmpTimestamp::new(5_000_000), &mut base).value,
            0
        );
        assert_eq!(
            rebase_timestamp(RtmpTimestamp::new(5_000_033), &mut base).value,
            33
        );
        assert_eq!(
            rebase_timestamp(RtmpTimestamp::new(5_000_066), &mut base).value,
            66
        );
    }

    #[test]
    fn rebasing_handles_timestamp_wraparound() {
        let mut base = Some(u32::MAX - 10);
        assert_eq!(rebase_timestamp(RtmpTimestamp::new(5), &mut base).value, 16);
    }
}
