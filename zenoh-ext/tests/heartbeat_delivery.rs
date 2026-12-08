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

//! A sporadic heartbeat sent while a link is congested is delivered once the link
//! drains again, so the subscriber recovers a last sample that was dropped.
//!
//! This test lives in its own file (its own process) because the zenoh runtimes are
//! process-global, and a blocked heartbeat may stall them.
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::Duration,
};

use common::{peer_config, StallingProxy};
use zenoh::{internal::ztimeout, Wait};
use zenoh_ext::{
    AdvancedPublisherBuilderExt, AdvancedSubscriberBuilderExt, CacheConfig, MissDetectionConfig,
    RecoveryConfig,
};

mod common;

const TIMEOUT: Duration = Duration::from_secs(60);
const KEY_EXPR: &str = "test/advanced/heartbeat/delivery";
const KEY_EXPR_FLOOD: &str = "test/advanced/heartbeat/delivery_flood";
// Much longer than the stall, so the blocked heartbeat does not close the link.
const WAIT_BEFORE_CLOSE: Duration = Duration::from_secs(20);
const HEARTBEAT_PERIOD: Duration = Duration::from_millis(100);
const STALL: Duration = Duration::from_secs(1);
const RECOVERY_BOUND: Duration = Duration::from_secs(5);
// Larger than half a batch, so that each sample fills a batch on its own.
const PAYLOAD_SIZE: usize = 40_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_advanced_sporadic_heartbeat_delivered_after_congestion() {
    zenoh_util::init_log_from_env_or("error");

    let port_a = zenoh_test::get_free_tcp_port();
    let endpoint_a = format!("tcp/127.0.0.1:{port_a}");

    // Session A: publisher with a cache and a sporadic heartbeat.
    let session_a = ztimeout!(zenoh::open(peer_config(
        Some(&endpoint_a),
        None,
        WAIT_BEFORE_CLOSE
    )))
    .unwrap();

    // Session B, linked to A through the proxy: a subscriber whose only means of
    // recovery is the heartbeat, and a plain subscriber that sees only what the
    // link carried.
    let proxy = StallingProxy::new(port_a);
    let endpoint_proxy = format!("tcp/127.0.0.1:{}", proxy.port);
    let session_b = ztimeout!(zenoh::open(peer_config(
        None,
        Some(&endpoint_proxy),
        WAIT_BEFORE_CLOSE
    )))
    .unwrap();
    let sub = ztimeout!(session_b
        .declare_subscriber(KEY_EXPR)
        .recovery(RecoveryConfig::default().heartbeat()))
    .unwrap();
    let plain_sub = ztimeout!(session_b.declare_subscriber(KEY_EXPR)).unwrap();
    let _sub_flood = ztimeout!(session_b
        .declare_subscriber(KEY_EXPR_FLOOD)
        .callback(|_| {}))
    .unwrap();

    let publ = ztimeout!(session_a
        .declare_publisher(KEY_EXPR)
        .cache(CacheConfig::default().max_samples(10))
        .sample_miss_detection(
            MissDetectionConfig::default().sporadic_heartbeat(HEARTBEAT_PERIOD)
        ))
    .unwrap();

    // Wait until A sees B and B's subscribers.
    let zid_b = session_b.zid();
    ztimeout!(async {
        while !session_a.info().peers_zid().await.any(|z| z == zid_b) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;

    ztimeout!(publ.put("first")).unwrap();
    let sample = ztimeout!(sub.recv_async()).unwrap();
    assert_eq!(sample.payload().try_to_string().unwrap().as_ref(), "first");
    let sample = ztimeout!(plain_sub.recv_async()).unwrap();
    assert_eq!(sample.payload().try_to_string().unwrap().as_ref(), "first");
    // Let the heartbeat for "first" go out.
    tokio::time::sleep(5 * HEARTBEAT_PERIOD).await;

    // Stop draining the A -> B link, then fill it with Drop samples from a plain
    // publisher. No sequence number changes meanwhile, so no heartbeat is sent, and
    // the flood ends with the link marked congested.
    proxy.stall();
    let stop_flood = Arc::new(AtomicBool::new(false));
    let flood_thread = thread::spawn({
        let stop = stop_flood.clone();
        let flood = session_a.declare_publisher(KEY_EXPR_FLOOD).wait().unwrap();
        move || {
            let payload = vec![0u8; PAYLOAD_SIZE];
            while !stop.load(Ordering::SeqCst) {
                let _ = flood.put(payload.clone()).wait();
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop_flood.store(true, Ordering::SeqCst);
    flood_thread.join().unwrap();

    // The last sample uses Drop and is dropped at once. Its Block heartbeat finds
    // no free batch and waits.
    ztimeout!(publ.put("last")).unwrap();
    tokio::time::sleep(STALL).await;
    assert!(sub.try_recv().unwrap().is_none());

    // Drain the link again, well before WAIT_BEFORE_CLOSE.
    proxy.unstall();
    let recovered = tokio::time::timeout(RECOVERY_BOUND, sub.recv_async()).await;
    let recovered = recovered
        .ok()
        .map(|s| s.unwrap().payload().try_to_string().unwrap().into_owned());
    // The link carried "last" only if it was not dropped; then nothing was recovered.
    let carried = plain_sub
        .try_recv()
        .unwrap()
        .map(|s| s.payload().try_to_string().unwrap().into_owned());
    let b_linked = session_a.info().peers_zid().await.any(|z| z == zid_b);

    // Clean up before asserting, so a failure does not leave sessions behind.
    ztimeout!(publ.undeclare()).unwrap();
    ztimeout!(session_b.close()).unwrap();
    proxy.close();
    ztimeout!(session_a.close()).unwrap();

    assert_eq!(
        carried, None,
        "the last sample was not dropped, so the test did not exercise the heartbeat"
    );
    assert_eq!(
        recovered.as_deref(),
        Some("last"),
        "the subscriber did not recover the last sample within {RECOVERY_BOUND:?} of the \
         link draining again"
    );
    assert!(b_linked, "the link to the subscriber was closed");
}
