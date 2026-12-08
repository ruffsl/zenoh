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

//! Helpers for the tests of a sporadic heartbeat on a link that stops draining.
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};

use zenoh_config::{EndPoint, EndPoints, WhatAmI};

/// A TCP proxy for a single connection. When `stalled` is set, it stops reading
/// from `upstream` but keeps the socket open, like a peer that stops draining.
pub struct StallingProxy {
    pub port: u16,
    stalled: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
}

impl StallingProxy {
    pub fn new(upstream_port: u16) -> Self {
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

    pub fn stall(&self) {
        self.stalled.store(true, Ordering::SeqCst);
    }

    // Not every test resumes the link.
    #[allow(dead_code)]
    pub fn unstall(&self) {
        self.stalled.store(false, Ordering::SeqCst);
    }

    pub fn close(&self) {
        for s in self.streams.lock().unwrap().iter() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

/// A peer with scouting off, so that it only links to the given endpoints.
pub fn peer_config(
    listen: Option<&str>,
    connect: Option<&str>,
    wait_before_close: Duration,
) -> zenoh::Config {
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
        &wait_before_close.as_micros().to_string(),
    )
    .unwrap();
    c
}
