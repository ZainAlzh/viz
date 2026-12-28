// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::dispatch::Job;
use crate::rpc::{PARSE_ERROR, RpcRequest, RpcWriter, WriterRegistry, error_response};
use anyhow::{Context, Result};
use interprocess::local_socket::{ListenerOptions, prelude::*};
use serde_json::Value;
use std::io::{self, BufReader, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::SyncSender;
use std::thread;
use viz_core::ipc::{
    MAX_RPC_LINE_BYTES, read_bounded_line, secure_socket_permissions, to_socket_name,
};

struct SharedStream(Arc<interprocess::local_socket::Stream>);

impl Read for SharedStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Write for SharedStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

const MAX_CONNECTIONS: usize = 64;

struct ConnPermit(Arc<AtomicUsize>);

impl Drop for ConnPermit {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Accepts local-socket (Windows named pipe / `0600` Unix domain socket) clients
/// and funnels their requests into the bounded worker pool. Every connection
/// also registers for push notifications.
pub fn serve_pipe(pipe: &str, jobs: SyncSender<Job>, writers: WriterRegistry) -> Result<()> {
    let name = to_socket_name(pipe)?;
    let listener = ListenerOptions::new()
        .name(name)
        .create_sync()
        .with_context(|| format!("failed to create the local socket '{pipe}'"))?;
    secure_socket_permissions(pipe);
    let active = Arc::new(AtomicUsize::new(0));
    let _ = thread::Builder::new()
        .name("viz-pipe-accept".to_string())
        .spawn(move || {
            for connection in listener.incoming() {
                let Ok(stream) = connection else {
                    continue;
                };
                let prev = active.fetch_add(1, Ordering::AcqRel);
                if prev >= MAX_CONNECTIONS {
                    active.fetch_sub(1, Ordering::AcqRel);
                    drop(stream);
                    continue;
                }
                let permit = ConnPermit(active.clone());
                let jobs = jobs.clone();
                let writers = writers.clone();
                let _ = thread::Builder::new()
                    .name("viz-pipe-conn".to_string())
                    .spawn(move || {
                        let _permit = permit;
                        serve_connection(stream, jobs, writers);
                    });
            }
        });
    Ok(())
}

fn serve_connection(
    stream: interprocess::local_socket::Stream,
    jobs: SyncSender<Job>,
    writers: WriterRegistry,
) {
    let shared = Arc::new(stream);
    let receive_half = SharedStream(shared.clone());
    let send_half = SharedStream(shared);
    let writer = RpcWriter::new(Box::new(send_half));
    let registration = writers.register(writer.clone());
    let mut reader = BufReader::new(receive_half);
    let mut line = String::new();
    loop {
        match read_bounded_line(&mut reader, &mut line, MAX_RPC_LINE_BYTES) {
            Ok(false) => break,
            Ok(true) => {}
            Err(error) => {
                let _ = writer.send(&error_response(
                    Value::Null,
                    PARSE_ERROR,
                    format!("invalid RPC frame: {error}"),
                ));
                break;
            }
        }
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<RpcRequest>(&line) {
            Ok(request) => {
                if jobs
                    .send(Job {
                        request,
                        writer: writer.clone(),
                    })
                    .is_err()
                {
                    break;
                }
            }
            Err(error) => {
                let _ = writer.send(&error_response(
                    Value::Null,
                    PARSE_ERROR,
                    format!("invalid JSON-RPC request: {error}"),
                ));
            }
        }
    }
    writers.deregister(registration);
}
