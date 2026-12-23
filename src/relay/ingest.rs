//! High-performance local RTMP ingest server for OBS Studio.
//!
//! Accepts OBS connections on the configured local address/port, validates the
//! application name and local stream key, caches codec sequence headers + metadata,
//! and fans out zero-copy `bytes::Bytes` packets into `FanoutHub`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rml_rtmp::handshake::{Handshake, HandshakeProcessResult, PeerType};
use rml_rtmp::sessions::{
    ServerSession, ServerSessionConfig, ServerSessionEvent, ServerSessionResult, StreamMetadata,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

use super::{
    IngestEvent, IngestStatus, LogLevel, MediaPacket, SharedState, inspect_audio_packet,
    inspect_video_packet, tune_tcp_socket,
};

pub async fn run_ingest_server(
    shared: Arc<SharedState>,
    event_tx: mpsc::UnboundedSender<IngestEvent>,
    mut stop_rx: watch::Receiver<bool>,
) {
    let (bind_addr, port) = match shared.config.read() {
        Ok(c) => (c.ingest.bind_addr.clone(), c.ingest.port),
        Err(_) => return,
    };

    let addr = if bind_addr.contains(':') && !bind_addr.starts_with('[') {
        format!("[{bind_addr}]:{port}")
    } else {
        format!("{bind_addr}:{port}")
    };
    let listener = match TcpListener::bind((bind_addr.as_str(), port)).await {
        Ok(l) => l,
        Err(e) => {
            let msg = format!("Failed to bind {addr}: {e}");
            shared.log(LogLevel::Error, "Ingest", &msg);
            shared.set_ingest_status(IngestStatus::Error(msg));
            return;
        }
    };

    shared.set_ingest_status(IngestStatus::Listening);
    shared.log(
        LogLevel::Info,
        "Ingest",
        format!("Listening for OBS on rtmp://{addr}"),
    );

    // One task per connection: a slow or hostile peer (port scanner, stalled
    // handshake) can never block accepting the next one, so OBS always gets in.
    loop {
        let accepted = tokio::select! {
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() {
                    break;
                }
                continue;
            }
            res = listener.accept() => res,
        };

        let (stream, peer_addr) = match accepted {
            Ok(pair) => pair,
            Err(e) => {
                shared.log(LogLevel::Warn, "Ingest", format!("Accept error: {e}"));
                continue;
            }
        };

        let buffer_kb = shared
            .config
            .read()
            .map(|c| c.perf.socket_buffer_kb)
            .unwrap_or(1024);
        tune_tcp_socket(&stream, buffer_kb);
        let peer_str = peer_addr.to_string();

        if shared.is_ingest_live() || shared.publishing.load(Ordering::Acquire) {
            shared.log(
                LogLevel::Warn,
                "Ingest",
                format!("Rejected extra connection from {peer_str} (a stream is already live)"),
            );
            drop(stream);
            continue;
        }

        shared.log(
            LogLevel::Info,
            "Ingest",
            format!("OBS connected from {peer_str}"),
        );

        let shared = Arc::clone(&shared);
        let event_tx = event_tx.clone();
        let mut conn_stop_rx = stop_rx.clone();
        // 0 = not publishing yet; otherwise the generation id of the live session.
        let published = Arc::new(AtomicU64::new(0));
        tokio::spawn(async move {
            let result = handle_obs_connection(
                stream,
                peer_str.clone(),
                shared.clone(),
                &event_tx,
                &mut conn_stop_rx,
                &published,
            )
            .await;

            if let Err(e) = result {
                shared.log(
                    LogLevel::Warn,
                    "Ingest",
                    format!("Session ended ({peer_str}): {e}"),
                );
            }

            // The publishing peer went away: release the publish slot and hand the
            // stream end (tagged with its generation) to the coordinator.
            let generation = published.load(Ordering::Acquire);
            if generation != 0 && !*conn_stop_rx.borrow() {
                shared.publishing.store(false, Ordering::Release);
                let _ = event_tx.send(IngestEvent::StreamEnded { generation });
            }
        });
    }
}

/// Everything one accepted OBS connection owns, bundled so the per-connection
/// handlers stay below clippy's argument limit.
struct ObsSession<'a> {
    stream: &'a mut TcpStream,
    peer: &'a str,
    event_tx: &'a mpsc::UnboundedSender<IngestEvent>,
    stop_rx: &'a mut watch::Receiver<bool>,
    /// Zero until this peer starts publishing, then the session generation id.
    published: &'a AtomicU64,
}

async fn handle_obs_connection(
    mut stream: TcpStream,
    peer: String,
    shared: Arc<SharedState>,
    event_tx: &mpsc::UnboundedSender<IngestEvent>,
    stop_rx: &mut watch::Receiver<bool>,
    published: &AtomicU64,
) -> Result<(), String> {
    // 1. RTMP Handshake (C0/C1/C2 <-> S0/S1/S2)
    let mut handshake = Handshake::new(PeerType::Server);
    let mut read_buf = vec![0u8; 64 * 1024];
    let remaining_after_handshake = loop {
        let n = tokio::select! {
            res = stop_rx.changed() => {
                if res.is_err() || *stop_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            res = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut read_buf)) => {
                match res {
                    Ok(Ok(0)) => return Err("Peer closed during handshake".to_owned()),
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => return Err(format!("Read error during handshake: {e}")),
                    Err(_) => return Err("Handshake timed out".to_owned()),
                }
            }
        };

        match handshake
            .process_bytes(&read_buf[..n])
            .map_err(|e| format!("Handshake error: {e:?}"))?
        {
            HandshakeProcessResult::InProgress { response_bytes } => {
                if !response_bytes.is_empty() {
                    stream
                        .write_all(&response_bytes)
                        .await
                        .map_err(|e| format!("Write handshake response: {e}"))?;
                }
            }
            HandshakeProcessResult::Completed {
                response_bytes,
                remaining_bytes,
            } => {
                if !response_bytes.is_empty() {
                    stream
                        .write_all(&response_bytes)
                        .await
                        .map_err(|e| format!("Write final handshake: {e}"))?;
                }
                break remaining_bytes;
            }
        }
    };

    // 2. RTMP Server Session
    let mut cfg = ServerSessionConfig::new();
    cfg.chunk_size = 4096;
    let (mut session, initial_results) =
        ServerSession::new(cfg).map_err(|e| format!("Create server session: {e:?}"))?;

    let mut is_publishing = false;

    let mut sess = ObsSession {
        stream: &mut stream,
        peer: &peer,
        event_tx,
        stop_rx,
        published,
    };
    process_server_results(
        initial_results,
        &mut session,
        &shared,
        &mut is_publishing,
        &mut sess,
    )
    .await?;

    if !remaining_after_handshake.is_empty() {
        let results = session
            .handle_input(&remaining_after_handshake)
            .map_err(|e| format!("RTMP parse error: {e:?}"))?;
        process_server_results(
            results,
            &mut session,
            &shared,
            &mut is_publishing,
            &mut sess,
        )
        .await?;
    }

    // 3. Hot-path ingest read loop
    loop {
        let n = tokio::select! {
            res = sess.stop_rx.changed() => {
                if res.is_err() || *sess.stop_rx.borrow() {
                    return Ok(());
                }
                continue;
            }
            res = tokio::time::timeout(Duration::from_secs(30), sess.stream.read(&mut read_buf)) => {
                match res {
                    Ok(Ok(0)) => {
                        if is_publishing {
                            shared.log(LogLevel::Info, "Ingest", format!("OBS disconnected ({peer})"));
                        }
                        return Ok(());
                    }
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => return Err(format!("Socket read failed: {e}")),
                    Err(_) => return Err("OBS read idle timeout (30s)".to_owned()),
                }
            }
        };

        shared
            .ingest_counters
            .bytes_in
            .fetch_add(n as u64, Ordering::Relaxed);

        let results = session
            .handle_input(&read_buf[..n])
            .map_err(|e| format!("RTMP input error: {e:?}"))?;

        let finished = process_server_results(
            results,
            &mut session,
            &shared,
            &mut is_publishing,
            &mut sess,
        )
        .await?;

        if finished {
            return Ok(());
        }
    }
}

async fn process_server_results(
    results: Vec<ServerSessionResult>,
    session: &mut ServerSession,
    shared: &Arc<SharedState>,
    is_publishing: &mut bool,
    sess: &mut ObsSession<'_>,
) -> Result<bool, String> {
    let mut queue = results;
    let mut idx = 0;

    while idx < queue.len() {
        let item = std::mem::replace(
            &mut queue[idx],
            ServerSessionResult::RaisedEvent(ServerSessionEvent::ClientChunkSizeChanged {
                new_chunk_size: 0,
            }),
        );
        idx += 1;

        match item {
            ServerSessionResult::OutboundResponse(packet) => {
                sess.stream
                    .write_all(&packet.bytes)
                    .await
                    .map_err(|e| format!("Write RTMP response: {e}"))?;
            }
            ServerSessionResult::RaisedEvent(event) => match event {
                ServerSessionEvent::ConnectionRequested {
                    request_id,
                    app_name,
                } => {
                    let expected_app = shared
                        .config
                        .read()
                        .map(|c| c.ingest.app_name.trim().trim_matches('/').to_owned())
                        .unwrap_or_else(|_| "live".to_owned());
                    let got = app_name.trim().trim_matches('/');
                    let more = if got == expected_app {
                        session
                            .accept_request(request_id)
                            .map_err(|e| format!("Accept connect: {e:?}"))?
                    } else {
                        shared.log(
                            LogLevel::Warn,
                            "Ingest",
                            format!(
                                "Rejected connect to app '/{got}' (expected '/{expected_app}')"
                            ),
                        );
                        session
                            .reject_request(
                                request_id,
                                "NetConnection.Connect.Rejected",
                                "Invalid RTMP application name",
                            )
                            .map_err(|e| format!("Reject connect: {e:?}"))?
                    };
                    queue.extend(more);
                }

                ServerSessionEvent::ReleaseStreamRequested { .. } => {
                    // Handled automatically by rml_rtmp; not an outstanding request.
                }

                ServerSessionEvent::PublishStreamRequested {
                    request_id,
                    stream_key,
                    ..
                } => {
                    let expected_key = shared
                        .config
                        .read()
                        .map(|c| c.ingest.stream_key.trim().to_owned())
                        .unwrap_or_default();
                    // Strip optional query string OBS/encoders may append to stream keys.
                    let provided = stream_key.split('?').next().unwrap_or("").trim();

                    if !expected_key.is_empty() && provided != expected_key {
                        shared.log(
                            LogLevel::Warn,
                            "Ingest",
                            "Rejected OBS publish: local stream key mismatch",
                        );
                        let more = session
                            .reject_request(
                                request_id,
                                "NetStream.Publish.BadName",
                                "Invalid local stream key",
                            )
                            .map_err(|e| format!("Reject publish: {e:?}"))?;
                        queue.extend(more);
                    } else if shared
                        .publishing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                    {
                        // Another connection already owns the publish slot (it may
                        // have been accepted before the coordinator flipped status).
                        shared.log(
                            LogLevel::Warn,
                            "Ingest",
                            "Rejected OBS publish: another stream is already live",
                        );
                        let more = session
                            .reject_request(
                                request_id,
                                "NetStream.Publish.BadName",
                                "Another stream is already live",
                            )
                            .map_err(|e| format!("Reject publish: {e:?}"))?;
                        queue.extend(more);
                    } else {
                        let more = match session.accept_request(request_id) {
                            Ok(more) => more,
                            Err(e) => {
                                shared.publishing.store(false, Ordering::Release);
                                return Err(format!("Accept publish: {e:?}"));
                            }
                        };
                        queue.extend(more);

                        let generation = shared.stream_seq.fetch_add(1, Ordering::AcqRel) + 1;
                        *is_publishing = true;
                        sess.published.store(generation, Ordering::Release);
                        shared.ingest_counters.reset();
                        if let Ok(mut h) = shared.headers.write() {
                            h.metadata = None;
                            h.video_seq_header = None;
                            h.audio_seq_header = None;
                            h.stream_summary = None;
                        }
                        shared.log(
                            LogLevel::Info,
                            "Ingest",
                            format!("OBS stream LIVE from {}", sess.peer),
                        );
                        let _ = sess.event_tx.send(IngestEvent::StreamStarted {
                            peer: sess.peer.to_owned(),
                            generation,
                        });
                    }
                }

                ServerSessionEvent::PublishStreamFinished { .. } => {
                    shared.log(LogLevel::Info, "Ingest", "OBS stopped publishing");
                    return Ok(true);
                }

                ServerSessionEvent::StreamMetadataChanged { metadata, .. } => {
                    let summary = format_metadata_summary(&metadata);
                    let meta = Arc::new(metadata);
                    if let Ok(mut h) = shared.headers.write() {
                        h.metadata = Some(Arc::clone(&meta));
                        h.stream_summary = summary.clone();
                    }
                    if let Some(s) = summary {
                        shared.log(LogLevel::Info, "Ingest", format!("Stream metadata: {s}"));
                    }
                    shared.fanout.broadcast(MediaPacket::Metadata(meta));
                }

                ServerSessionEvent::VideoDataReceived {
                    data, timestamp, ..
                } => {
                    let (is_keyframe, is_seq_header) = inspect_video_packet(&data);
                    if is_seq_header && let Ok(mut h) = shared.headers.write() {
                        h.video_seq_header = Some(data.clone());
                    }
                    shared
                        .ingest_counters
                        .video_frames
                        .fetch_add(1, Ordering::Relaxed);
                    shared.fanout.broadcast(MediaPacket::Video {
                        timestamp,
                        data,
                        is_keyframe,
                        is_seq_header,
                    });
                }

                ServerSessionEvent::AudioDataReceived {
                    data, timestamp, ..
                } => {
                    let is_seq_header = inspect_audio_packet(&data);
                    if is_seq_header && let Ok(mut h) = shared.headers.write() {
                        h.audio_seq_header = Some(data.clone());
                    }
                    shared
                        .ingest_counters
                        .audio_frames
                        .fetch_add(1, Ordering::Relaxed);
                    shared.fanout.broadcast(MediaPacket::Audio {
                        timestamp,
                        data,
                        is_seq_header,
                    });
                }

                ServerSessionEvent::ClientChunkSizeChanged { new_chunk_size }
                    if new_chunk_size > 0 =>
                {
                    shared.log(
                        LogLevel::Info,
                        "Ingest",
                        format!("OBS chunk size set to {new_chunk_size} bytes"),
                    );
                }

                _ => {}
            },
            ServerSessionResult::UnhandleableMessageReceived(_) => {}
        }
    }

    Ok(false)
}

fn format_metadata_summary(meta: &StreamMetadata) -> Option<String> {
    let mut parts = Vec::new();
    if let (Some(w), Some(h)) = (meta.video_width, meta.video_height) {
        if let Some(fps) = meta.video_frame_rate {
            parts.push(format!("{w}x{h} @ {fps:.0} fps"));
        } else {
            parts.push(format!("{w}x{h}"));
        }
    }
    if let Some(v_kbps) = meta.video_bitrate_kbps
        && v_kbps > 0
    {
        parts.push(format!("{v_kbps} kbps video"));
    }
    if let Some(sr) = meta.audio_sample_rate
        && sr > 0
    {
        parts.push(format!("{} kHz audio", sr / 1000));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(" · "))
    }
}
