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
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};

use common::{peer_config, StallingProxy};
use zenoh::{internal::ztimeout, Wait};
use zenoh_ext::{
    AdvancedPublisherBuilderExt, AdvancedSubscriberBuilderExt, MissDetectionConfig, RecoveryConfig,
};

mod common;

const TIMEOUT: Duration = Duration::from_secs(60);
const KEY_EXPR: &str = "test/advanced/heartbeat/net_runtime";
const WAIT_BEFORE_CLOSE: Duration = Duration::from_secs(5);
const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);
// How long a new peer may take to link while the congested link is stuck.
// Much shorter than WAIT_BEFORE_CLOSE.
const LINK_BOUND: Duration = Duration::from_millis(1500);
// Larger than half a batch, so that each sample fills a batch on its own.
const PAYLOAD_SIZE: usize = 40_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_advanced_sporadic_heartbeat_does_not_block_net_runtime() {
    zenoh_util::init_log_from_env_or("error");

    let port_a = zenoh_test::get_free_tcp_port();
    let endpoint_a = format!("tcp/127.0.0.1:{port_a}");

    // Session A: publisher with a sporadic heartbeat.
    let session_a = ztimeout!(zenoh::open(peer_config(
        Some(&endpoint_a),
        None,
        WAIT_BEFORE_CLOSE
    )))
    .unwrap();

    // Session B: subscriber with heartbeat recovery, linked to A through the proxy.
    let proxy = StallingProxy::new(port_a);
    let endpoint_proxy = format!("tcp/127.0.0.1:{}", proxy.port);
    let session_b = ztimeout!(zenoh::open(peer_config(
        None,
        Some(&endpoint_proxy),
        WAIT_BEFORE_CLOSE
    )))
    .unwrap();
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
        let session_c = zenoh::open(peer_config(None, Some(&endpoint_a), WAIT_BEFORE_CLOSE))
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
