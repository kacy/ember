//! Built-in benchmark tool for ember.
//!
//! Spawns multiple async tasks, each with its own pipelined `ember_client::Client`
//! connection, to measure throughput and latency under controlled workloads.

use std::fmt::{self, Write as _};
use std::io::{Cursor, Write as _};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use clap::Args;
use colored::Colorize;
use ember_client::{ClientConfig, TlsClientConfig};
use ember_protocol::Frame;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::{watch, Barrier};

use crate::connect::{self, AuthCredentials};

/// Read buffer capacity for benchmark connections (64 KiB).
const BENCH_READ_BUF_CAPACITY: usize = 64 * 1024;

/// Maximum total latency samples retained across all workers so huge runs
/// (e.g. tens of millions of requests) stay within bounded memory.
const MAX_TOTAL_LATENCY_SAMPLES: usize = 1_000_000;

/// Pre-encoded fixed RESP3 frames reused across batches without reallocation.
const PING_WIRE: &[u8] = b"*1\r\n$4\r\nPING\r\n";
const MULTI_WIRE: &[u8] = b"*1\r\n$5\r\nMULTI\r\n";
const EXEC_WIRE: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";

/// Arguments for the built-in benchmark.
#[derive(Debug, Args)]
pub(crate) struct BenchmarkArgs {
    /// Total number of requests to send.
    #[arg(short = 'n', long, default_value_t = 100_000)]
    pub(crate) requests: u64,

    /// Number of concurrent client connections.
    #[arg(short = 'c', long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..))]
    pub(crate) clients: u32,

    /// Number of commands to pipeline per batch.
    #[arg(short = 'P', long, default_value_t = 1)]
    pub(crate) pipeline: u32,

    /// Size of the value payload in bytes.
    #[arg(short = 'd', long = "data-size", default_value_t = 64)]
    pub(crate) data_size: usize,

    /// Comma-separated list of tests to run (e.g. "set,get,ping").
    #[arg(short = 't', long, default_value = "set,get")]
    pub(crate) tests: String,

    /// Number of unique keys to use.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) keyspace: u64,

    /// Quiet mode: only print the summary line for each test.
    #[arg(short = 'q', long)]
    pub(crate) quiet: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PrepopulateKind {
    Strings,
    Hashes,
}

impl PrepopulateKind {
    fn label(self) -> &'static str {
        match self {
            Self::Strings => "keys",
            Self::Hashes => "hash keys",
        }
    }

    fn encode_cmd(self, dst: &mut BytesMut, key_index: u64, value: &[u8]) {
        let mut key_buf = [0u8; 32];
        match self {
            Self::Strings => {
                let key = format_stack(&mut key_buf, format_args!("key:{key_index:012}"));
                write_resp_cmd(dst, &[b"SET", key, value]);
            }
            Self::Hashes => {
                let key = format_stack(&mut key_buf, format_args!("hash:{key_index:012}"));
                write_resp_cmd(dst, &[b"HSET", key, b"field", value]);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WorkloadKind {
    Ping,
    Set,
    Get,
    /// `MULTI` + `SET` + `EXEC` per operation (measures transaction overhead).
    Multi,
    LPush,
    SAdd,
    ZAdd,
    HSet,
    HGet,
}

impl WorkloadKind {
    const VALID_NAMES: &'static str = "ping, set, get, multi, lpush, sadd, zadd, hset, hget";

    fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "ping" => Some(Self::Ping),
            "set" => Some(Self::Set),
            "get" => Some(Self::Get),
            "multi" => Some(Self::Multi),
            "lpush" => Some(Self::LPush),
            "sadd" => Some(Self::SAdd),
            "zadd" => Some(Self::ZAdd),
            "hset" => Some(Self::HSet),
            "hget" => Some(Self::HGet),
            _ => None,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Ping => "PING",
            Self::Set => "SET",
            Self::Get => "GET",
            Self::Multi => "MULTI/SET/EXEC",
            Self::LPush => "LPUSH",
            Self::SAdd => "SADD",
            Self::ZAdd => "ZADD",
            Self::HSet => "HSET",
            Self::HGet => "HGET",
        }
    }

    fn prepopulate_kind(self) -> Option<PrepopulateKind> {
        match self {
            Self::Get => Some(PrepopulateKind::Strings),
            Self::HGet => Some(PrepopulateKind::Hashes),
            _ => None,
        }
    }

    /// Key prefix per data-type family so mixed workloads like
    /// `-t set,get,lpush,sadd,zadd,hset,hget` do not collide with `WRONGTYPE`.
    fn key_prefix(self) -> &'static str {
        match self {
            Self::Ping | Self::Set | Self::Get | Self::Multi => "key",
            Self::LPush => "list",
            Self::SAdd => "set",
            Self::ZAdd => "zset",
            Self::HSet | Self::HGet => "hash",
        }
    }

    /// Encodes one command directly into `dst` with zero intermediate heap
    /// allocations.
    fn encode_cmd(self, dst: &mut BytesMut, rng: &mut impl Rng, keyspace: u64, value: &[u8]) {
        if matches!(self, Self::Ping) {
            dst.extend_from_slice(PING_WIRE);
            return;
        }

        let mut key_buf = [0u8; 32];
        let prefix = self.key_prefix();
        let key_idx = rng.random_range(0..keyspace);
        let key = format_stack(&mut key_buf, format_args!("{prefix}:{key_idx:012}"));
        match self {
            Self::Ping => unreachable!(),
            Self::Set | Self::Multi => write_resp_cmd(dst, &[b"SET", key, value]),
            Self::Get => write_resp_cmd(dst, &[b"GET", key]),
            Self::LPush => write_resp_cmd(dst, &[b"LPUSH", key, value]),
            Self::SAdd => {
                let mut mem_buf = [0u8; 32];
                let id = rng.random_range(0_u64..1_000_000);
                let member = format_stack(&mut mem_buf, format_args!("m:{id}"));
                write_resp_cmd(dst, &[b"SADD", key, member]);
            }
            Self::ZAdd => {
                let mut score_buf = [0u8; 40];
                let score_val = rng.random_range(0.0_f64..1_000_000.0);
                let score = format_stack(&mut score_buf, format_args!("{score_val}"));
                let mut mem_buf = [0u8; 32];
                let id = rng.random_range(0_u64..1_000_000);
                let member = format_stack(&mut mem_buf, format_args!("m:{id}"));
                write_resp_cmd(dst, &[b"ZADD", key, score, member]);
            }
            Self::HSet => write_resp_cmd(dst, &[b"HSET", key, b"field", value]),
            Self::HGet => write_resp_cmd(dst, &[b"HGET", key, b"field"]),
        }
    }

    fn fill_batch(
        self,
        cmds: &mut Vec<Bytes>,
        ser_buf: &mut BytesMut,
        rng: &mut impl Rng,
        batch: usize,
        keyspace: u64,
        value: &[u8],
    ) {
        cmds.clear();
        match self {
            Self::Ping => cmds.resize(batch, Bytes::from_static(PING_WIRE)),
            Self::Multi => {
                for _ in 0..batch {
                    cmds.push(Bytes::from_static(MULTI_WIRE));
                    self.encode_cmd(ser_buf, rng, keyspace, value);
                    cmds.push(ser_buf.split().freeze());
                    cmds.push(Bytes::from_static(EXEC_WIRE));
                }
            }
            _ => {
                for _ in 0..batch {
                    self.encode_cmd(ser_buf, rng, keyspace, value);
                    cmds.push(ser_buf.split().freeze());
                }
            }
        }
    }
}

/// Parses and validates a comma-separated list of workload names.
fn parse_workloads(tests: &str) -> Result<Vec<WorkloadKind>, String> {
    let mut workloads = Vec::new();
    for raw in tests.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let Some(kind) = WorkloadKind::from_name(raw) else {
            return Err(format!(
                "unknown workload: {raw} (valid: {})",
                WorkloadKind::VALID_NAMES
            ));
        };
        workloads.push(kind);
    }
    if workloads.is_empty() {
        return Err(format!(
            "no workloads specified (valid: {})",
            WorkloadKind::VALID_NAMES
        ));
    }
    Ok(workloads)
}

/// Runs the benchmark with the given arguments.
pub(crate) fn run_benchmark(
    args: &BenchmarkArgs,
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    connect::run_with_runtime(run_benchmark_async(args, host, port, auth, tls))
}

fn bench_client_config(tls: Option<&TlsClientConfig>) -> ClientConfig {
    connect::client_config(tls)
        .with_read_buf_capacity(BENCH_READ_BUF_CAPACITY)
        .with_read_timeout(None)
}

async fn run_benchmark_async(
    args: &BenchmarkArgs,
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let workloads = match parse_workloads(&args.tests) {
        Ok(w) => w,
        Err(msg) => {
            eprintln!("{}", msg.red());
            return ExitCode::FAILURE;
        }
    };

    let client_cfg = bench_client_config(tls);

    println!();
    println!("{}", "=== ember benchmark ===".bold());
    println!("server:     {}:{}", host.cyan(), port.to_string().cyan());
    println!("requests:   {}", format_num(args.requests));
    println!("clients:    {}", args.clients);
    println!("pipeline:   {}", args.pipeline);
    println!("data size:  {} bytes", args.data_size);
    println!();

    for kind in workloads {
        if let Some(prep) = kind.prepopulate_kind() {
            if !args.quiet {
                println!(
                    "  pre-populating {} {}...",
                    format_num(args.keyspace),
                    prep.label()
                );
            }
            if let Err(e) = prepopulate(args, host, port, auth, &client_cfg, prep).await {
                eprintln!("{}", e.red());
                return ExitCode::FAILURE;
            }
        }

        if let Err(e) = run_workload(args, host, port, auth, &client_cfg, kind).await {
            eprintln!("{}", e.red());
            return ExitCode::FAILURE;
        }
    }

    println!();
    ExitCode::SUCCESS
}

/// Splits `total` work items evenly across at most `clients` workers, returning
/// `(start_offset, count)` for each non-empty worker.
fn shard_work(total: u64, clients: usize) -> Vec<(u64, u64)> {
    let workers = total.min(clients as u64) as usize;
    if workers == 0 {
        return Vec::new();
    }
    let per_worker = total / workers as u64;
    let remainder = total % workers as u64;
    (0..workers)
        .map(|i| {
            let idx = i as u64;
            let start = per_worker * idx + idx.min(remainder);
            let count = per_worker + u64::from(idx < remainder);
            (start, count)
        })
        .collect()
}

/// Awaits every spawned worker handle to completion, returning all results or
/// the first error encountered.
async fn join_workers<T>(
    handles: Vec<tokio::task::JoinHandle<Result<T, String>>>,
    panic_label: &str,
) -> Result<Vec<T>, String> {
    let mut results = Vec::with_capacity(handles.len());
    let mut first_err: Option<String> = None;

    for handle in handles {
        match handle.await {
            Ok(Ok(val)) => results.push(val),
            Ok(Err(e)) => {
                first_err.get_or_insert(e);
            }
            Err(e) => {
                first_err.get_or_insert_with(|| format!("{panic_label}: {e}"));
            }
        }
    }

    match first_err {
        Some(err) => Err(err),
        None => Ok(results),
    }
}

async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    let _ = rx.wait_for(|&cancelled| cancelled).await;
}

struct WorkerParams {
    host: String,
    port: u16,
    auth: Option<AuthCredentials>,
    client_cfg: ClientConfig,
    kind: WorkloadKind,
    count: u64,
    pipeline: usize,
    keyspace: u64,
    value: Bytes,
    max_samples: usize,
    barrier: Arc<Barrier>,
    cancel_tx: Arc<watch::Sender<bool>>,
    cancel_rx: watch::Receiver<bool>,
}

async fn run_worker(mut params: WorkerParams) -> Result<(u64, Vec<Duration>), String> {
    let connect_res = tokio::select! {
        biased;
        _ = wait_cancelled(&mut params.cancel_rx) => return Ok((0, Vec::new())),
        res = connect::connect_raw_with_auth(
            &params.host,
            params.port,
            params.auth.as_ref(),
            &params.client_cfg,
        ) => res,
    };

    // Signal cancellation if setup fails so sibling workers and the
    // coordinator exit immediately rather than running the workload.
    let mut conn = match connect_res {
        Ok(c) => c,
        Err(e) => {
            params.cancel_tx.send_replace(true);
            return Err(format!("connection failed: {e}"));
        }
    };

    let estimated_batches = (params.count as usize).div_ceil(params.pipeline);
    let mut latencies = Vec::with_capacity(estimated_batches.min(params.max_samples));
    let mut batches_seen: usize = 0;
    let mut sent: u64 = 0;

    tokio::select! {
        biased;
        _ = wait_cancelled(&mut params.cancel_rx) => {
            conn.disconnect().await;
            return Ok((0, Vec::new()));
        }
        _ = params.barrier.wait() => {}
    }

    let mut rng = StdRng::from_os_rng();
    let mut ser_buf = BytesMut::new();
    let cmds_cap = if matches!(params.kind, WorkloadKind::Multi) {
        params.pipeline * 3
    } else {
        params.pipeline
    };
    let mut cmds: Vec<Bytes> = Vec::with_capacity(cmds_cap);

    while sent < params.count {
        if *params.cancel_rx.borrow() {
            break;
        }

        let batch = params.pipeline.min((params.count - sent) as usize);
        params.kind.fill_batch(
            &mut cmds,
            &mut ser_buf,
            &mut rng,
            batch,
            params.keyspace,
            &params.value,
        );

        let start = Instant::now();
        let batch_res = tokio::select! {
            biased;
            _ = wait_cancelled(&mut params.cancel_rx) => {
                conn.disconnect().await;
                return Ok((sent, latencies));
            }
            res = conn.send_raw_batch(&cmds) => res,
        };
        let frames = match batch_res {
            Ok(f) => f,
            Err(e) => {
                params.cancel_tx.send_replace(true);
                conn.disconnect().await;
                return Err(format!("pipeline error: {e}"));
            }
        };
        let elapsed = start.elapsed();

        if let Err(e) = check_batch_responses(&frames) {
            params.cancel_tx.send_replace(true);
            conn.disconnect().await;
            return Err(e);
        }

        let per_cmd = elapsed / (batch as u32).max(1);
        batches_seen += 1;
        if latencies.len() < params.max_samples {
            latencies.push(per_cmd);
        } else {
            // Reservoir sampling keeps the latency distribution unbiased
            // under bounded memory for very large runs.
            let slot = rng.random_range(0..batches_seen);
            if slot < params.max_samples {
                latencies[slot] = per_cmd;
            }
        }

        sent += batch as u64;
    }

    conn.disconnect().await;
    Ok((sent, latencies))
}

/// Runs a single workload benchmark.
async fn run_workload(
    args: &BenchmarkArgs,
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    client_cfg: &ClientConfig,
    kind: WorkloadKind,
) -> Result<(), String> {
    let pipeline = args.pipeline.max(1) as usize;
    let value = generate_value(args.data_size);
    let shards = shard_work(args.requests, args.clients as usize);
    let workers = shards.len();

    // Only clients with requests participate in the barrier; the coordinator
    // is the extra participant so wall_start excludes connection setup time.
    let barrier = Arc::new(Barrier::new(workers + 1));
    let (cancel_tx, mut cancel_rx) = watch::channel(false);
    let cancel_tx = Arc::new(cancel_tx);
    let max_samples = (MAX_TOTAL_LATENCY_SAMPLES / workers.max(1)).max(1024);

    let handles = shards
        .into_iter()
        .map(|(_, count)| {
            tokio::spawn(run_worker(WorkerParams {
                host: host.to_string(),
                port,
                auth: auth.cloned(),
                client_cfg: client_cfg.clone(),
                kind,
                count,
                pipeline,
                keyspace: args.keyspace,
                value: value.clone(),
                max_samples,
                barrier: Arc::clone(&barrier),
                cancel_tx: Arc::clone(&cancel_tx),
                cancel_rx: cancel_tx.subscribe(),
            }))
        })
        .collect();

    let setup_cancelled = tokio::select! {
        biased;
        _ = wait_cancelled(&mut cancel_rx) => true,
        _ = barrier.wait() => false,
    };
    let wall_start = Instant::now();

    let worker_results = join_workers(handles, "task panicked").await?;
    if setup_cancelled {
        return Err("benchmark aborted during connection setup".into());
    }

    let mut total_ops: u64 = 0;
    let mut all_latencies: Vec<Duration> = Vec::new();
    for (ops, lats) in worker_results {
        total_ops += ops;
        all_latencies.extend(lats);
    }

    let wall_elapsed = wall_start.elapsed();
    let ops_sec = if wall_elapsed.as_secs_f64() > 0.0 {
        total_ops as f64 / wall_elapsed.as_secs_f64()
    } else {
        0.0
    };

    all_latencies.sort_unstable();

    let p50 = percentile(&all_latencies, 50.0);
    let p99 = percentile(&all_latencies, 99.0);
    let p999 = percentile(&all_latencies, 99.9);
    let max = all_latencies.last().copied().unwrap_or_default();

    println!(
        "{}: {} rps    p50: {}  p99: {}  p99.9: {}  max: {}",
        kind.label().bold(),
        format_num(ops_sec as u64).green(),
        format_duration(p50),
        format_duration(p99),
        format_duration(p999),
        format_duration(max),
    );

    Ok(())
}

/// Pre-populates keys before a read benchmark (`GET` or `HGET`) so reads hit
/// existing data instead of returning nil.
async fn prepopulate(
    args: &BenchmarkArgs,
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    client_cfg: &ClientConfig,
    kind: PrepopulateKind,
) -> Result<(), String> {
    let value = generate_value(args.data_size);
    let pipeline = args.pipeline.max(1) as usize;
    let shards = shard_work(args.keyspace, args.clients.max(1) as usize);
    let (cancel_tx, _) = watch::channel(false);
    let cancel_tx = Arc::new(cancel_tx);

    let handles = shards
        .into_iter()
        .map(|(start, count)| {
            let host = host.to_string();
            let auth = auth.cloned();
            let value = value.clone();
            let client_cfg = client_cfg.clone();
            let cancel_tx = Arc::clone(&cancel_tx);
            let mut cancel_rx = cancel_tx.subscribe();

            tokio::spawn(async move {
                let connect_res = tokio::select! {
                    biased;
                    _ = wait_cancelled(&mut cancel_rx) => return Ok::<(), String>(()),
                    res = connect::connect_raw_with_auth(&host, port, auth.as_ref(), &client_cfg) => res,
                };
                let mut conn = match connect_res {
                    Ok(c) => c,
                    Err(e) => {
                        cancel_tx.send_replace(true);
                        return Err(format!("prepopulate connect: {e}"));
                    }
                };

                let mut sent: u64 = 0;
                let mut ser_buf = BytesMut::new();
                let mut cmds = Vec::with_capacity(pipeline);

                while sent < count {
                    if *cancel_rx.borrow() {
                        break;
                    }
                    let batch = pipeline.min((count - sent) as usize);
                    cmds.clear();
                    for offset in 0..batch as u64 {
                        kind.encode_cmd(&mut ser_buf, start + sent + offset, &value);
                        cmds.push(ser_buf.split().freeze());
                    }

                    let batch_res = tokio::select! {
                        biased;
                        _ = wait_cancelled(&mut cancel_rx) => {
                            conn.disconnect().await;
                            return Ok(());
                        }
                        res = conn.send_raw_batch(&cmds) => res,
                    };
                    let frames = match batch_res {
                        Ok(f) => f,
                        Err(e) => {
                            cancel_tx.send_replace(true);
                            conn.disconnect().await;
                            return Err(format!("prepopulate error: {e}"));
                        }
                    };
                    if let Err(e) = check_batch_responses(&frames) {
                        cancel_tx.send_replace(true);
                        conn.disconnect().await;
                        return Err(e);
                    }

                    sent += batch as u64;
                }

                conn.disconnect().await;
                Ok::<(), String>(())
            })
        })
        .collect();

    join_workers(handles, "prepopulate panic").await?;
    Ok(())
}

/// Writes a RESP3 array of bulk strings directly into `dst` without allocating
/// an intermediate `Frame` tree.
fn write_resp_cmd(dst: &mut BytesMut, parts: &[&[u8]]) {
    let _ = write!(dst, "*{}\r\n", parts.len());
    for part in parts {
        let _ = write!(dst, "${}\r\n", part.len());
        dst.extend_from_slice(part);
        dst.extend_from_slice(b"\r\n");
    }
}

fn format_stack<'a>(buf: &'a mut [u8], args: fmt::Arguments<'_>) -> &'a [u8] {
    let mut cur = Cursor::new(&mut buf[..]);
    let _ = cur.write_fmt(args);
    let len = cur.position() as usize;
    &buf[..len]
}

/// Checks a batch of server reply frames for `Frame::Error` (including errors
/// nested inside `EXEC` result arrays).
fn check_batch_responses(frames: &[Frame]) -> Result<(), String> {
    for frame in frames {
        match frame {
            Frame::Error(e) => return Err(format!("server error: {e}")),
            Frame::Array(items) => {
                for item in items {
                    if let Frame::Error(e) = item {
                        return Err(format!("server error: {e}"));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Generates a random lowercase ASCII value payload of `size` bytes.
fn generate_value(size: usize) -> Bytes {
    let mut rng = rand::rng();
    let buf: Vec<u8> = (0..size).map(|_| rng.random_range(b'a'..=b'z')).collect();
    Bytes::from(buf)
}

/// Computes a percentile from a sorted slice of durations.
pub(crate) fn percentile(sorted: &[Duration], pct: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((pct / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Formats a duration as a human-readable latency string.
fn format_duration(d: Duration) -> String {
    let us = d.as_micros();
    if us < 1000 {
        format!("{us}us")
    } else {
        format!("{:.2}ms", d.as_secs_f64() * 1000.0)
    }
}

/// Formats a large number with comma separators.
fn format_num(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::with_capacity(s.len() + s.len() / 3);
    for (i, ch) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(ch);
    }
    result.chars().rev().collect()
}

#[cfg(test)]
mod tests {
    use std::process::ExitCode;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::{Bytes, BytesMut};
    use clap::Parser;
    use ember_protocol::Frame;
    use rand::rngs::StdRng;
    use rand::SeedableRng;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{
        bench_client_config, check_batch_responses, format_duration, format_num, generate_value,
        parse_workloads, percentile, run_benchmark_async, run_workload, BenchmarkArgs,
        PrepopulateKind, WorkloadKind, EXEC_WIRE, MULTI_WIRE, PING_WIRE,
    };
    use crate::connect::AuthCredentials;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        bench: BenchmarkArgs,
    }

    #[test]
    fn clap_default_args() {
        let cli = TestCli::try_parse_from(["ember-cli"]).unwrap();
        assert_eq!(cli.bench.requests, 100_000);
        assert_eq!(cli.bench.clients, 50);
        assert_eq!(cli.bench.pipeline, 1);
        assert_eq!(cli.bench.data_size, 64);
        assert_eq!(cli.bench.tests, "set,get");
        assert_eq!(cli.bench.keyspace, 100_000);
        assert!(!cli.bench.quiet);
    }

    #[test]
    fn clap_rejects_zero_clients_and_keyspace() {
        assert!(TestCli::try_parse_from(["ember-cli", "-c", "0"]).is_err());
        assert!(TestCli::try_parse_from(["ember-cli", "--keyspace", "0"]).is_err());
    }

    #[test]
    fn workload_kind_parsing_and_metadata() {
        assert_eq!(WorkloadKind::from_name("PING"), Some(WorkloadKind::Ping));
        assert_eq!(WorkloadKind::from_name("get"), Some(WorkloadKind::Get));
        assert_eq!(WorkloadKind::from_name("HGet"), Some(WorkloadKind::HGet));
        assert_eq!(WorkloadKind::from_name("bogus"), None);

        assert_eq!(WorkloadKind::Multi.label(), "MULTI/SET/EXEC");
        assert_eq!(
            WorkloadKind::Get.prepopulate_kind(),
            Some(PrepopulateKind::Strings)
        );
        assert_eq!(
            WorkloadKind::HGet.prepopulate_kind(),
            Some(PrepopulateKind::Hashes)
        );
        assert_eq!(WorkloadKind::Set.prepopulate_kind(), None);
    }

    #[test]
    fn workload_wire_encoding_matches_resp3() {
        let mut rng = StdRng::seed_from_u64(42);
        let mut buf = BytesMut::new();

        WorkloadKind::Ping.encode_cmd(&mut buf, &mut rng, 100, b"hello");
        assert_eq!(&buf[..], PING_WIRE);
        assert_eq!(MULTI_WIRE, b"*1\r\n$5\r\nMULTI\r\n");
        assert_eq!(EXEC_WIRE, b"*1\r\n$4\r\nEXEC\r\n");

        buf.clear();
        WorkloadKind::Set.encode_cmd(&mut buf, &mut rng, 100, b"hello");
        assert!(buf.starts_with(b"*3\r\n$3\r\nSET\r\n$16\r\nkey:"));
        assert!(buf.ends_with(b"$5\r\nhello\r\n"));

        buf.clear();
        WorkloadKind::Get.encode_cmd(&mut buf, &mut rng, 100, b"hello");
        assert!(buf.starts_with(b"*2\r\n$3\r\nGET\r\n$16\r\nkey:"));
    }

    #[test]
    fn prepopulate_encodes_distinct_keys_matching_frame_serialize() {
        let mut h0 = BytesMut::new();
        let mut h1 = BytesMut::new();
        PrepopulateKind::Hashes.encode_cmd(&mut h0, 0, b"val");
        PrepopulateKind::Hashes.encode_cmd(&mut h1, 1, b"val");
        assert_ne!(h0, h1);

        let mut expected = BytesMut::new();
        Frame::Array(vec![
            Frame::Bulk(Bytes::from_static(b"HSET")),
            Frame::Bulk(Bytes::from_static(b"hash:000000000000")),
            Frame::Bulk(Bytes::from_static(b"field")),
            Frame::Bulk(Bytes::from_static(b"val")),
        ])
        .serialize(&mut expected);
        assert_eq!(h0, expected);

        let mut s0 = BytesMut::new();
        let mut s1 = BytesMut::new();
        PrepopulateKind::Strings.encode_cmd(&mut s0, 0, b"val");
        PrepopulateKind::Strings.encode_cmd(&mut s1, 1, b"val");
        assert_ne!(s0, s1);
    }

    #[test]
    fn check_batch_responses_catches_top_level_and_exec_errors() {
        assert!(check_batch_responses(&[
            Frame::Simple("OK".into()),
            Frame::Null,
            Frame::Integer(1),
        ])
        .is_ok());

        assert!(check_batch_responses(&[
            Frame::Simple("OK".into()),
            Frame::Error("WRONGTYPE".into()),
        ])
        .is_err());

        assert!(check_batch_responses(&[Frame::Array(vec![
            Frame::Simple("OK".into()),
            Frame::Error("OOM".into()),
        ])])
        .is_err());
    }

    #[test]
    fn percentile_empty_and_single() {
        assert_eq!(percentile(&[], 50.0), Duration::ZERO);

        let d = vec![Duration::from_millis(5)];
        assert_eq!(percentile(&d, 50.0), Duration::from_millis(5));
        assert_eq!(percentile(&d, 99.0), Duration::from_millis(5));
    }

    #[test]
    fn percentile_multiple() {
        let mut latencies: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        latencies.sort_unstable();

        let p50 = percentile(&latencies, 50.0);
        assert!(p50 >= Duration::from_millis(49) && p50 <= Duration::from_millis(51));

        let p99 = percentile(&latencies, 99.0);
        assert!(p99 >= Duration::from_millis(98) && p99 <= Duration::from_millis(100));

        assert_eq!(percentile(&latencies, 99.9), Duration::from_millis(100));
    }

    #[test]
    fn format_num_basic() {
        assert_eq!(format_num(0), "0");
        assert_eq!(format_num(999), "999");
        assert_eq!(format_num(1000), "1,000");
        assert_eq!(format_num(100_000), "100,000");
        assert_eq!(format_num(1_000_000), "1,000,000");
    }

    #[test]
    fn generate_value_sizes() {
        let v = generate_value(64);
        assert_eq!(v.len(), 64);
        assert!(v.iter().all(u8::is_ascii_lowercase));
        assert!(generate_value(0).is_empty());
    }

    #[test]
    fn format_duration_units() {
        assert_eq!(format_duration(Duration::from_micros(0)), "0us");
        assert_eq!(format_duration(Duration::from_micros(500)), "500us");
        assert_eq!(format_duration(Duration::from_micros(1500)), "1.50ms");
    }

    #[tokio::test]
    async fn unknown_workload_returns_failure() {
        assert!(parse_workloads("set,bogus").is_err());
        assert!(parse_workloads("  , ").is_err());

        let args = BenchmarkArgs {
            requests: 10,
            clients: 1,
            pipeline: 1,
            data_size: 16,
            tests: "ping,not_a_workload".into(),
            keyspace: 10,
            quiet: true,
        };
        let code = run_benchmark_async(&args, "127.0.0.1", 1, None, None).await;
        assert_eq!(code, ExitCode::FAILURE);
    }

    #[tokio::test]
    async fn worker_setup_failure_cancels_siblings_without_running_workload() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let workload_cmds_seen = Arc::new(AtomicUsize::new(0));
        let seen_clone = Arc::clone(&workload_cmds_seen);

        // First worker authenticates OK, second worker gets WRONGPASS.
        let server = tokio::spawn(async move {
            let mut conns = Vec::new();
            for i in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 256];
                let _ = sock.read(&mut buf).await.unwrap();
                if i == 0 {
                    sock.write_all(b"+OK\r\n").await.unwrap();
                    conns.push(sock);
                } else {
                    sock.write_all(b"-WRONGPASS bad credentials\r\n")
                        .await
                        .unwrap();
                }
            }
            // Observe if the authenticated sibling mistakenly sends PING commands.
            for mut sock in conns {
                let mut buf = [0u8; 256];
                while let Ok(n) = sock.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("PING") {
                        seen_clone.fetch_add(1, Ordering::Relaxed);
                        let _ = sock.write_all(b"+PONG\r\n").await;
                    }
                }
            }
        });

        let args = BenchmarkArgs {
            requests: 10_000,
            clients: 2,
            pipeline: 1,
            data_size: 16,
            tests: "ping".into(),
            keyspace: 100,
            quiet: true,
        };
        let auth = AuthCredentials::password_only("secret");
        let cfg = bench_client_config(None);

        let res = tokio::time::timeout(
            Duration::from_secs(3),
            run_workload(
                &args,
                "127.0.0.1",
                port,
                Some(&auth),
                &cfg,
                WorkloadKind::Ping,
            ),
        )
        .await
        .expect("benchmark should cancel siblings promptly instead of hanging");

        assert!(res.is_err());
        server.await.unwrap();
        assert_eq!(
            workload_cmds_seen.load(Ordering::Relaxed),
            0,
            "sibling worker must not send workload commands after another worker fails auth"
        );
    }
}
