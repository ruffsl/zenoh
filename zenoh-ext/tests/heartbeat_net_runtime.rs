//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! A sporadic heartbeat stuck on a congested link must not stall the Net runtime.
//!
//! This test lives in its own file (its own process) because the zenoh runtimes are
//! process-global: while the bug is present, it stalls every session in the process.
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use zenoh::{internal::ztimeout, Wait};
use zenoh_config::{EndPoint, EndPoints, WhatAmI};
use zenoh_ext::{
    AdvancedPublisherBuilderExt, AdvancedSubscriberBuilderExt, MissDetectionConfig, RecoveryConfig,
};

const TIMEOUT: Duration = Duration::from_secs(60);
const KEY_EXPR: &str = "test/advanced/heartbeat/net_runtime";
const WAIT_BEFORE_CLOSE: Duration = Duration::from_secs(5);
const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);
// How long a new peer may take to link while the congested link is stuck.
// Much shorter than WAIT_BEFORE_CLOSE.
const LINK_BOUND: Duration = Duration::from_millis(1500);
// Larger than half a batch, so that each sample fills a batch on its own.
const PAYLOAD_SIZE: usize = 40_000;

/// A TCP proxy for a single connection. When `stalled` is set, it stops reading
/// from `upstream` but keeps the socket open, like a peer that stops draining.
struct StallingProxy {
    port: u16,
    stalled: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

impl StallingProxy {
    fn new(upstream_port: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stalled = Arc::new(AtomicBool::new(false));
        let streams = Arc::new(Mutex::new(Vec::new()));
        let (s, st) = (stalled.clone(), streams.clone());
        thread::spawn(move || {
            let (downstream, _) = listener.accept().unwrap();
            let upstream = TcpStream::connect(("127.0.0.1", upstream_port)).unwrap();
            st.lock().unwrap().extend([
                downstream.try_clone().unwrap(),
                upstream.try_clone().unwrap(),
            ]);
            let (mut d_rx, mut u_tx) = (
                downstream.try_clone().unwrap(),
                upstream.try_clone().unwrap(),
            );
            thread::spawn(move || {
                let _ = std::io::copy(&mut d_rx, &mut u_tx);
            });
            let (mut u_rx, mut d_tx) = (upstream, downstream);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                if s.load(Ordering::SeqCst) {
                    // Hold the socket open without reading from it.
                    thread::sleep(Duration::from_millis(10));
                    continue;
                }
                match u_rx.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => {
                        if d_tx.write_all(&buf[..n]).is_err() {
                            return;
                        }
                    }
                }
            }
        });
        Self {
            port,
            stalled,
            streams,
        }
    }

    fn stall(&self) {
        self.stalled.store(true, Ordering::SeqCst);
    }

    fn close(&self) {
        for s in self.streams.lock().unwrap().iter() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

fn peer_config(listen: Option<&str>, connect: Option<&str>) -> zenoh::Config {
    let mut c = zenoh::Config::default();
    let _ = c.set_mode(Some(WhatAmI::Peer));
    c.scouting.multicast.set_enabled(Some(false)).unwrap();
    c.scouting.gossip.set_enabled(Some(false)).unwrap();
    if let Some(l) = listen {
        c.listen
            .endpoints
            .set(vec![l.parse::<EndPoint>().unwrap()])
            .unwrap();
    }
    if let Some(e) = connect {
        c.connect
            .endpoints
            .set(vec![e.parse::<EndPoints>().unwrap()])
            .unwrap();
    }
    c.insert_json5(
        "transport/link/tx/queue/congestion_control/block/wait_before_close",
        &WAIT_BEFORE_CLOSE.as_micros().to_string(),
    )
    .unwrap();
    c
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_advanced_sporadic_heartbeat_does_not_block_net_runtime() {
    zenoh_util::init_log_from_env_or("error");

    let port_a = zenoh_test::get_free_tcp_port();
    let endpoint_a = format!("tcp/127.0.0.1:{port_a}");

    // Session A: publisher with a sporadic heartbeat.
    let session_a = ztimeout!(zenoh::open(peer_config(Some(&endpoint_a), None))).unwrap();

    // Session B: subscriber with heartbeat recovery, linked to A through the proxy.
    let proxy = StallingProxy::new(port_a);
    let endpoint_proxy = format!("tcp/127.0.0.1:{}", proxy.port);
    let session_b = ztimeout!(zenoh::open(peer_config(None, Some(&endpoint_proxy)))).unwrap();
    let _sub = ztimeout!(session_b
        .declare_subscriber(KEY_EXPR)
        .callback(|_| {})
        .recovery(RecoveryConfig::default().heartbeat()))
    .unwrap();

    let publ = ztimeout!(session_a.declare_publisher(KEY_EXPR).sample_miss_detection(
        MissDetectionConfig::default().sporadic_heartbeat(HEARTBEAT_PERIOD)
    ))
    .unwrap();

    // Wait until A sees B and B's subscriber, so the heartbeat is routed to B.
    let zid_b = session_b.zid();
    ztimeout!(async {
        while !session_a.info().peers_zid().await.any(|z| z == zid_b) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Stop draining the A -> B link, then flood it. Data samples use Drop; the
    // sequence number changes every period, so the Block heartbeat is sent, finds
    // no free batch, and waits for up to WAIT_BEFORE_CLOSE.
    proxy.stall();
    let stop = Arc::new(AtomicBool::new(false));
    let publisher_thread = thread::spawn({
        let stop = stop.clone();
        move || {
            let payload = vec![0u8; PAYLOAD_SIZE];
            while !stop.load(Ordering::SeqCst) {
                let _ = publ.put(payload.clone()).wait();
            }
            publ
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Session C: a new peer connecting to A. Its connector runs on the Net runtime.
    let zid_a = session_a.zid();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let start = Instant::now();
        let session_c = zenoh::open(peer_config(None, Some(&endpoint_a)))
            .wait()
            .unwrap();
        while !session_c.info().peers_zid().wait().any(|z| z == zid_a) {
            if start.elapsed() > TIMEOUT {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = tx.send((start.elapsed(), session_c));
    });

    let linked = rx.recv_timeout(LINK_BOUND);

    // Clean up before asserting, so a failure does not leave sessions behind.
    // Close B before the proxy, so that B does not keep retrying a dead endpoint.
    stop.store(true, Ordering::SeqCst);
    ztimeout!(session_b.close()).unwrap();
    proxy.close();
    let late = linked
        .is_err()
        .then(|| rx.recv_timeout(TIMEOUT).ok())
        .flatten();
    let publ = publisher_thread.join().unwrap();
    ztimeout!(publ.undeclare()).unwrap();

    match linked {
        Ok((elapsed, session_c)) => {
            tracing::info!("C linked to A in {:?}", elapsed);
            ztimeout!(session_c.close()).unwrap();
        }
        Err(_) => {
            let elapsed = late.as_ref().map(|(d, _)| *d);
            if let Some((_, session_c)) = late {
                ztimeout!(session_c.close()).unwrap();
            }
            panic!(
                "a new peer could not link to A within {LINK_BOUND:?} while a sporadic \
                 heartbeat was blocked on a stalled link (wait_before_close = \
                 {WAIT_BEFORE_CLOSE:?}); it linked after {elapsed:?}"
            );
        }
    }
    ztimeout!(session_a.close()).unwrap();
}
