//! Independent loopback-only HTTP/1.1 driver for benchmarks/native_load.py.
//! One in-flight request per connection. Every response must match the checked fixture.

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Barrier;

async fn worker(
    socket: TcpStream,
    count: usize,
    gate: Arc<Barrier>,
    packet: Arc<Vec<u8>>,
    expected: Arc<Vec<u8>>,
    status_prefix: Arc<String>,
) -> std::io::Result<Vec<u64>> {
    let mut stream = BufReader::new(socket);
    let mut line = String::with_capacity(128);
    let mut body = vec![0; expected.len()];
    let mut timings = Vec::with_capacity(count);
    gate.wait().await;
    for _ in 0..count {
        let start = Instant::now();
        stream.get_mut().write_all(&packet).await?;
        line.clear();
        stream.read_line(&mut line).await?;
        assert!(line.starts_with(status_prefix.as_str()));
        let mut size = None;
        loop {
            line.clear();
            assert_ne!(stream.read_line(&mut line).await?, 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            if name.eq_ignore_ascii_case("content-length") {
                size = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        assert_eq!(size, Some(expected.len()));
        stream.read_exact(&mut body).await?;
        assert_eq!(body.as_slice(), expected.as_slice());
        timings.push(start.elapsed().as_nanos() as u64);
    }
    Ok(timings)
}

async fn run() {
    let args: Vec<_> = std::env::args().collect();
    let port: u16 = args[1].parse().unwrap();
    let connections: usize = args[2].parse().unwrap();
    let count: usize = args[3].parse().unwrap();
    assert!(connections > 0 && count > 0);
    let packet = Arc::new(std::fs::read(&args[4]).unwrap());
    let expected = Arc::new(std::fs::read(&args[5]).unwrap());
    let gate = Arc::new(Barrier::new(connections + 1));
    let threaded = args.iter().skip(6).any(|arg| arg == "--threads");
    let expected_status: u16 = args
        .windows(2)
        .find(|w| w[0] == "--status")
        .and_then(|w| w[1].parse().ok())
        .unwrap_or(200);
    let status_prefix = Arc::new(format!("HTTP/1.1 {expected_status} "));
    assert!(!threaded || connections <= 128);
    let mut workers = Vec::new();
    for _ in 0..connections {
        let stream = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let request_loop = worker(stream, count, gate.clone(), packet.clone(), expected.clone(), status_prefix.clone());
        workers.push(if threaded {
            // One blocked OS thread per client, sharing the runtime I/O reactor.
            let runtime = tokio::runtime::Handle::current();
            tokio::task::spawn_blocking(move || runtime.block_on(request_loop))
        } else {
            tokio::spawn(request_loop)
        });
    }
    let mut latencies = Vec::with_capacity(connections * count);
    let start = Instant::now();
    gate.wait().await;
    for worker in workers {
        latencies.extend(worker.await.unwrap().unwrap());
    }
    let elapsed = start.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let n = latencies.len();
    let p = |q: usize| latencies[n * q / 100] as f64 / 1e6;
    println!(
        r#"{{"requests":{},"errors":0,"requests_per_second":{},"p50_ms":{},"p95_ms":{},"p99_ms":{}}}"#,
        n, n as f64 / elapsed, p(50), p(95), p(99)
    );
}

#[tokio::main(worker_threads = 4)]
async fn main() {
    tokio::time::timeout(Duration::from_secs(60), run()).await.unwrap();
}
