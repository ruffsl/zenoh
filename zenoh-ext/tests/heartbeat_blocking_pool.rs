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

//! Many sporadic heartbeats stuck on one congested link must not use up the Net
//! runtime's blocking threads, which the link callbacks of new links also need.
//!
//! This test lives in its own file (its own process) because the zenoh runtimes are
//! process-global.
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
const KEY_EXPR: &str = "test/advanced/heartbeat/blocking_pool";
const KEY_EXPR_FLOOD: &str = "test/advanced/heartbeat/blocking_pool_flood";
const KEY_EXPR_PROBE: &str = "test/advanced/heartbeat/blocking_pool_probe";
const WAIT_BEFORE_CLOSE: Duration = Duration::from_secs(5);
const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);
// More than a runtime's blocking threads (max_blocking_threads, 50 by default).
const PUBLISHERS: usize = 64;
// How long a new peer may take to receive data while the congested link is stuck.
// Much shorter than WAIT_BEFORE_CLOSE.
const DATA_BOUND: Duration = Duration::from_millis(1500);
// Larger than half a batch, so that each sample fills a batch on its own.
const PAYLOAD_SIZE: usize = 40_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_advanced_sporadic_heartbeats_do_not_exhaust_blocking_threads() {
    zenoh_util::init_log_from_env_or("error");

    let port_a = zenoh_test::get_free_tcp_port();
    let endpoint_a = format!("tcp/127.0.0.1:{port_a}");

    // Session A: many publishers, each with a sporadic heartbeat.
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
        .declare_subscriber(format!("{KEY_EXPR}/**"))
        .callback(|_| {})
        .recovery(RecoveryConfig::default().heartbeat()))
    .unwrap();
    let _sub_flood = ztimeout!(session_b
        .declare_subscriber(KEY_EXPR_FLOOD)
        .callback(|_| {}))
    .unwrap();

    let mut publishers = Vec::new();
    for i in 0..PUBLISHERS {
        publishers.push(
            ztimeout!(session_a
                .declare_publisher(format!("{KEY_EXPR}/{i}"))
                .sample_miss_detection(
                    MissDetectionConfig::default().sporadic_heartbeat(HEARTBEAT_PERIOD)
                ))
            .unwrap(),
        );
    }

    // Wait until A sees B and B's subscribers, so the heartbeats are routed to B.
    let zid_b = session_b.zid();
    ztimeout!(async {
        while !session_a.info().peers_zid().await.any(|z| z == zid_b) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Stop draining the A -> B link, then fill it with Drop samples from a plain
    // publisher. No sequence number changes meanwhile, so no heartbeat is sent, and
    // the flood ends with the link marked congested.
    proxy.stall();
    let stop_flood = Arc::new(AtomicBool::new(false));
    let flood_thread = thread::spawn({
        let stop = stop_flood.clone();
        let publ = session_a.declare_publisher(KEY_EXPR_FLOOD).wait().unwrap();
        move || {
            let payload = vec![0u8; PAYLOAD_SIZE];
            while !stop.load(Ordering::SeqCst) {
                let _ = publ.put(payload.clone()).wait();
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop_flood.store(true, Ordering::SeqCst);
    flood_thread.join().unwrap();

    // Change every sequence number. The samples use Drop and are dropped at once.
    // Within a period each publisher sends its Block heartbeat, which finds no free
    // batch and waits for up to WAIT_BEFORE_CLOSE.
    for publ in &publishers {
        let _ = publ.put("data").wait();
    }
    tokio::time::sleep(5 * HEARTBEAT_PERIOD).await;

    // A publishes to a key only C subscribes to, on the healthy A -> C link.
    let stop_probe = Arc::new(AtomicBool::new(false));
    let probe_thread = thread::spawn({
        let stop = stop_probe.clone();
        let publ = session_a.declare_publisher(KEY_EXPR_PROBE).wait().unwrap();
        move || {
            while !stop.load(Ordering::SeqCst) {
                let _ = publ.put("probe").wait();
                thread::sleep(Duration::from_millis(10));
            }
        }
    });

    // Session C: a new peer connecting to A. Its connector runs on the Net runtime,
    // and its link starts reading only once the link callback, run on one of Net's
    // blocking threads, has returned. Receiving data from A shows that it did.
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let start = Instant::now();
        let session_c = zenoh::open(peer_config(None, Some(&endpoint_a), WAIT_BEFORE_CLOSE))
            .wait()
            .unwrap();
        let sub = session_c.declare_subscriber(KEY_EXPR_PROBE).wait().unwrap();
        let payload = sub
            .recv_timeout(TIMEOUT)
            .ok()
            .flatten()
            .map(|s| s.payload().try_to_string().unwrap().into_owned());
        let _ = tx.send((start.elapsed(), payload, session_c));
    });

    let received = rx.recv_timeout(DATA_BOUND);

    // Clean up before asserting, so a failure does not leave sessions behind.
    // Close B before the proxy, so that B does not keep retrying a dead endpoint.
    let late = received
        .is_err()
        .then(|| rx.recv_timeout(TIMEOUT).ok())
        .flatten();
    stop_probe.store(true, Ordering::SeqCst);
    probe_thread.join().unwrap();
    ztimeout!(session_b.close()).unwrap();
    proxy.close();
    for publ in publishers {
        ztimeout!(publ.undeclare()).unwrap();
    }

    match received {
        Ok((elapsed, payload, session_c)) => {
            tracing::info!("C received data from A after {:?}", elapsed);
            ztimeout!(session_c.close()).unwrap();
            assert_eq!(payload.as_deref(), Some("probe"));
        }
        Err(_) => {
            let elapsed = late.as_ref().map(|(d, _, _)| *d);
            if let Some((_, _, session_c)) = late {
                ztimeout!(session_c.close()).unwrap();
            }
            panic!(
                "a new peer received no data from A within {DATA_BOUND:?} while {PUBLISHERS} \
                 sporadic heartbeats were blocked on a stalled link (wait_before_close = \
                 {WAIT_BEFORE_CLOSE:?}); it received data after {elapsed:?}"
            );
        }
    }
    ztimeout!(session_a.close()).unwrap();
}
