#![cfg(feature = "smoltcp-backend")]

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing_subscriber::EnvFilter;
use turmoil::{
    net::smoltcp::{TcpListener, TcpStream},
    Builder, Result,
};

const PORT: u16 = 1738;

async fn bind() -> std::result::Result<TcpListener, std::io::Error> {
    // For smoltcp with IP medium, we need to bind to the actual host IP, not 0.0.0.0
    // Get the current host's IP using turmoil's lookup
    let host_ip = turmoil::lookup("server");
    TcpListener::bind((host_ip, PORT)).await
}

async fn bind_port(port: u16) -> std::result::Result<TcpListener, std::io::Error> {
    // For smoltcp with IP medium, we need to bind to the actual host IP, not 0.0.0.0
    // Get the current host's IP using turmoil's lookup
    let host_ip = turmoil::lookup("server");
    TcpListener::bind((host_ip, port)).await
}

#[derive(Clone)]
struct SimElapsedTime;
impl tracing_subscriber::fmt::time::FormatTime for SimElapsedTime {
    fn format_time(&self, w: &mut tracing_subscriber::fmt::format::Writer<'_>) -> std::fmt::Result {
        // Prints real time and sim elapsed time. Example: 2024-01-10T17:06:57.020452Z [76ms]
        tracing_subscriber::fmt::time()
            .format_time(w)
            .and_then(|()| write!(w, " [{:?}]", turmoil::sim_elapsed().unwrap_or_default()))
    }
}

fn init_tracing() {
    // Enable tracing to see what's happening
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_timer(SimElapsedTime)
        .try_init();
}

#[test]
fn smoltcp_basic_connect_and_transfer() -> Result {
    init_tracing();
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(5))
        .build();

    let server_port = 8000;
    sim.host("server", move || async move {
        tracing::info!("Server: binding to port {server_port}");
        let listener = bind_port(server_port).await?;
        tracing::info!("Server: bound, waiting for connection");

        let (mut stream, addr) = listener.accept().await?;
        tracing::info!("Server: accepted connection from {:?}", addr);

        // Echo server
        let mut buf = [0u8; 1024];
        let n = stream.read(&mut buf).await?;
        tracing::info!("Server: read {} bytes", n);
        stream.write_all(&buf[..n]).await?;
        tracing::info!("Server: wrote {} bytes", n);

        Ok(())
    });

    sim.client("client", async move {
        tracing::info!("Client: connecting to server:{server_port}",);
        let mut stream = TcpStream::connect(("server", server_port)).await?;
        tracing::info!("Client: connected");

        // Send data
        stream.write_all(b"Hello, smoltcp!").await?;
        tracing::info!("Client: wrote data");

        // Read echo
        let mut buf = [0u8; 1024];
        let n = stream.read(&mut buf).await?;
        tracing::info!("Client: read {} bytes", n);

        assert_eq!(&buf[..n], b"Hello, smoltcp!");

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_ephemeral_port() -> Result {
    let mut sim = Builder::new().build();

    sim.client("server", async {
        let listener = bind_port(0).await?;

        let addr = listener.local_addr()?;
        assert_ne!(addr.port(), 0);
        assert!(addr.port() >= 49152);

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_multiple_connections() -> Result {
    init_tracing();
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;

        for i in 0..3 {
            let (mut stream, _) = listener.accept().await?;
            let mut buf = [0u8; 1];
            stream.read_exact(&mut buf).await?;
            assert_eq!(buf[0], i);
        }

        Ok(())
    });

    sim.client("client", async {
        for i in 0..3 {
            let mut stream = TcpStream::connect(("server", PORT)).await?;
            stream.write_u8(i).await?;
        }

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_large_transfer() -> Result {
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;
        let (mut stream, _) = listener.accept().await?;

        // Read large data
        let mut buf = vec![0u8; 10000];
        stream.read_exact(&mut buf).await?;

        // Verify pattern
        for (i, &byte) in buf.iter().enumerate() {
            assert_eq!(byte, (i % 256) as u8);
        }

        // Send acknowledgment
        stream.write_u8(42).await?;

        Ok(())
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        // Send large data with pattern
        let data: Vec<u8> = (0..10000).map(|i| (i % 256) as u8).collect();
        stream.write_all(&data).await?;

        // Wait for acknowledgment
        let ack = stream.read_u8().await?;
        assert_eq!(ack, 42);

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_bidirectional_transfer() -> Result {
    init_tracing();
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;
        let (mut stream, _) = listener.accept().await?;

        tracing::info!("server->client connection established");

        // Send greeting
        stream.write_all(b"Hello from server").await?;

        // Receive response
        let mut buf = [0u8; 1024];
        let n = stream.read(&mut buf).await?;
        assert_eq!(&buf[..n], b"Hello from client");

        Ok(())
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        tracing::info!("client->server connection established");

        // Receive greeting
        let mut buf = [0u8; 1024];
        tracing::info!("client->server connection established");
        let n = stream.read(&mut buf).await?;
        assert_eq!(&buf[..n], b"Hello from server");

        // Send response
        stream.write_all(b"Hello from client").await?;

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_connection_refused() -> Result {
    init_tracing();
    let mut sim = Builder::new()
        // need to run for 30s to let timeout occur
        .simulation_duration(Duration::from_secs(30))
        .build();

    sim.client("client", async {
        // Try to connect to non-existent server
        let result = TcpStream::connect(("192.168.0.2", PORT)).await;

        // Should fail with connection refused or similar error
        assert!(result.is_err());

        Ok(())
    });

    sim.run()?;

    // connection timeout is set at 15s
    assert!(sim.elapsed() >= Duration::from_secs(15));
    Ok(())
}

#[test]
fn smoltcp_read_eof() -> Result {
    init_tracing();
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;
        let (mut stream, _) = listener.accept().await?;

        // Send data and close
        stream.write_all(b"goodbye").await?;
        Ok(())
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        // Read data
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await?;

        assert_eq!(&buf, b"goodbye");

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_concurrent_streams() -> Result {
    init_tracing();
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;

        // Accept two connections concurrently
        let (mut s1, _) = listener.accept().await?;
        tracing::info!("server conn1 connection established");

        let (mut s2, _) = listener.accept().await?;
        tracing::info!("server conn2 connection established");

        // Handle both streams
        let h1 = tokio::spawn(async move {
            let v = s1.read_u8().await?;
            tracing::info!("server conn1 got: {v}");
            s1.write_u8(v + 1).await?;
            Ok::<_, std::io::Error>(())
        });

        let h2 = tokio::spawn(async move {
            let v = s2.read_u8().await?;
            tracing::info!("server conn2 got: {v}");
            s2.write_u8(v + 1).await?;
            Ok::<_, std::io::Error>(())
        });

        let (r1, r2) = tokio::join!(h1, h2);

        r1.unwrap()?;
        r2.unwrap()?;

        Ok(())
    });

    sim.client("client", async {
        let mut s1 = TcpStream::connect(("server", PORT)).await?;
        tracing::info!("client conn1 connection established");
        let mut s2 = TcpStream::connect(("server", PORT)).await?;
        tracing::info!("client conn2 connection established");

        // Send on both streams
        s1.write_u8(10).await?;
        s2.write_u8(20).await?;

        // Read responses
        let r1 = s1.read_u8().await?;
        tracing::info!("client conn1 got: {r1}");
        let r2 = s2.read_u8().await?;
        tracing::info!("client conn2 got: {r2}");

        assert_eq!(r1, 11);
        assert_eq!(r2, 21);

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_write_then_read() -> Result {
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;

        loop {
            let (mut stream, _) = listener.accept().await?;

            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                while let Ok(n) = stream.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    stream.write_all(&buf[..n]).await.ok();
                }
            });
        }
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        // Multiple write-read cycles
        for i in 0..5 {
            let msg = format!("Message {}", i);
            stream.write_all(msg.as_bytes()).await?;

            let mut buf = vec![0u8; msg.len()];
            stream.read_exact(&mut buf).await?;

            assert_eq!(buf, msg.as_bytes());
        }

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_listener_local_addr() -> Result {
    let mut sim = Builder::new().build();

    sim.client("server", async {
        let listener = bind().await?;
        let addr = listener.local_addr()?;

        assert_eq!(addr.port(), PORT);

        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_graceful_close() -> Result {
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;
        let (stream, _) = listener.accept().await?;

        // Explicitly close the connection gracefully
        stream.close().await?;

        Ok(())
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        // Give time for server to abort
        tokio::time::sleep(Duration::from_millis(100)).await;

        // Try to read - should get EOF because connection was closed
        let mut buf = Vec::new();
        let result = stream.read_to_end(&mut buf).await?;

        assert_eq!(result, 0, "should get EOF from terminated connection");
        Ok(())
    });

    sim.run()
}

#[test]
fn smoltcp_abort_connection() -> Result {
    init_tracing();
    let mut sim = Builder::new().build();

    sim.host("server", || async {
        let listener = bind().await?;
        let (stream, _) = listener.accept().await?;

        tracing::info!("server aborting connection");
        // Immediately abort the connection (RST)
        stream.abort();

        // keep the server awake so the listener is still around
        tokio::time::sleep(Duration::from_secs(10)).await;

        Ok(())
    });

    sim.client("client", async {
        let mut stream = TcpStream::connect(("server", PORT)).await?;

        // Give time for server to abort
        tokio::time::sleep(Duration::from_millis(100)).await;

        tracing::info!("client attempting a write");

        // Try to write - should fail because connection was aborted
        stream.write_u8(123).await.unwrap();
        let flush_result = stream.flush().await.unwrap_err();

        assert_eq!(flush_result.kind(), std::io::ErrorKind::BrokenPipe);

        Ok(())
    });

    sim.run()
}

#[test]
fn rtt() -> Result {
    init_tracing();
    const TCP_CAPACITY: usize = 1460 * 3 + 1; // exactly 3 TCP packets with MTU=1500 plus one byte
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(5))
        .tcp_capacity(TCP_CAPACITY)
        .build();

    let server_port = 8000;
    sim.host("server", move || async move {
        tracing::info!("Server: binding to port {server_port}");
        let listener = bind_port(server_port).await?;
        tracing::info!("Server: bound, waiting for connection");

        let (mut stream, addr) = listener.accept().await?;
        tracing::info!("Server: accepted connection from {:?}", addr);

        // /dev/null
        let mut buf = vec![0u8; TCP_CAPACITY];
        let n = stream.read_exact(&mut buf).await?;
        tracing::info!("Server: read {} bytes", n);

        stream.write_u64(n as u64).await.unwrap();
        tracing::info!("Server: wrote response");

        Ok(())
    });

    sim.client("client", async move {
        tracing::info!("Client: connecting to server:{server_port}",);
        let mut stream = TcpStream::connect(("server", server_port)).await?;
        tracing::info!("Client: connected");

        // Send data (just enough that it will fill the buffer and then some since each packet has 40B of overhead)
        let buf = vec![0u8; TCP_CAPACITY];
        stream.write_all(&buf).await?;
        tracing::info!("Client: wrote all bytes");
        stream.flush().await?;
        tracing::info!("Client: flushed bytes");

        let bytes_acked = stream.read_u64().await.unwrap();
        tracing::info!("Client: got server response");

        assert_eq!(bytes_acked as usize, buf.len());

        Ok(())
    });

    let latency = Duration::from_millis(100);
    sim.set_link_latency("client", "server", latency);
    sim.set_link_latency("server", "client", latency);

    sim.run()?;

    // [  0ms]: Client SYN ->
    // [100ms]:             SYN received
    //                <- Server SYN/ACK
    // [200ms]: Client ACK
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    // [300ms]:             Server receives ACK + data
    //                <- Server ACK
    // [400ms]: Receives ACK
    //          Flushes buffer
    //          [Packet 1B] PSH|ACK ->
    //          "Client wrote all bytes"
    // [500ms]:               Server received
    //                <- Server FIN|ACK|PSH (data: 8 bytes)
    // [600ms]: Client receives server response
    let expected_time = latency * 2 // TCP handshake -- client receives server SYN-ACK and starts sending data (2x1460 chunks of data??)
        + latency * 3 // main payload, sent in two batches since Nagle prevents us from sending a 1 byte payload
        + latency; // get server response

    let elapsed = sim.elapsed();

    assert!(
        elapsed >= expected_time && elapsed < expected_time + Duration::from_millis(50),
        "should be approx {elapsed:?} ~ {expected_time:?}",
    );

    Ok(())
}

#[test]
fn rtt_nodelay() -> Result {
    init_tracing();
    const TCP_CAPACITY: usize = 1460 * 3 + 1; // exactly 3 TCP packets with MTU=1500 plus one byte
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(5))
        .tcp_capacity(TCP_CAPACITY)
        .build();

    let server_port = 8000;
    sim.host("server", move || async move {
        tracing::info!("Server: binding to port {server_port}");
        let listener = bind_port(server_port).await?;
        tracing::info!("Server: bound, waiting for connection");

        let (mut stream, addr) = listener.accept().await?;
        stream.set_nodelay();
        tracing::info!("Server: accepted connection from {:?}", addr);

        // /dev/null
        let mut buf = vec![0u8; TCP_CAPACITY];
        let n = stream.read_exact(&mut buf).await?;
        tracing::info!("Server: read {} bytes", n);

        stream.write_u64(n as u64).await.unwrap();

        Ok(())
    });

    sim.client("client", async move {
        tracing::info!("Client: connecting to server:{server_port}",);
        let mut stream = TcpStream::connect(("server", server_port)).await?;
        stream.set_nodelay();
        tracing::info!("Client: connected");

        // Send data (just enough that it will fill the buffer and then some)
        let buf = vec![0u8; TCP_CAPACITY];
        stream.write_all(&buf).await?;
        tracing::info!("Client: wrote all bytes");
        stream.flush().await?;
        tracing::info!("Client: flushed bytes");

        let bytes_acked = stream.read_u64().await.unwrap();

        assert_eq!(bytes_acked as usize, buf.len());

        Ok(())
    });

    let latency = Duration::from_millis(100);
    sim.set_link_latency("client", "server", latency);
    sim.set_link_latency("server", "client", latency);

    sim.run()?;

    // [  0ms]: Client SYN ->
    // [100ms]:             SYN received
    //                <- Server SYN/ACK
    // [200ms]: Client ACK
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    //          [Packet 1B]     ->
    // [300ms]:             Server receives ACK + data
    //                <- Server FIN|ACK|PSH (data: 8 bytes)
    // [400ms]: Client receives server response
    let expected_time = latency * 2 // TCP handshake -- client receives server SYN-ACK and starts sending data (2x1460 chunks of data??)
        + latency // main payload, sent in one batche
        + latency; // get server response

    let elapsed = sim.elapsed();

    assert!(
        elapsed >= expected_time && elapsed < expected_time + Duration::from_millis(50),
        "should be approx {elapsed:?} ~ {expected_time:?}",
    );

    Ok(())
}

#[test]
fn variable_rtt() -> Result {
    init_tracing();
    const TCP_CAPACITY: usize = 128 * 1024;
    let mut sim = Builder::new()
        .simulation_duration(Duration::from_secs(5))
        .tcp_capacity(TCP_CAPACITY)
        .build();

    let server_port = 8000;
    sim.host("server", move || async move {
        tracing::info!("Server: binding to port {server_port}");
        let listener = bind_port(server_port).await?;
        tracing::info!("Server: bound, waiting for connection");

        let (mut stream, addr) = listener.accept().await?;
        tracing::info!("Server: accepted connection from {:?}", addr);

        // /dev/null
        let mut buf = vec![0u8; TCP_CAPACITY * 2];
        let n = stream.read_exact(&mut buf).await?;
        tracing::info!("Server: read {} bytes", n);

        stream.write_u64(n as u64).await.unwrap();
        tracing::info!("Server: wrote response");

        Ok(())
    });

    sim.client("client", async move {
        tracing::info!("Client: connecting to server:{server_port}",);
        let mut stream = TcpStream::connect(("server", server_port)).await?;
        tracing::info!("Client: connected");

        // Send data (just enough that it will fill the buffer and then some since each packet has 40B of overhead)
        let buf = vec![0u8; TCP_CAPACITY * 2];
        stream.write_all(&buf).await?;
        tracing::info!("Client: wrote all bytes");
        stream.flush().await?;
        tracing::info!("Client: flushed bytes");

        let bytes_acked = stream.read_u64().await.unwrap();
        tracing::info!("Client: got server response");

        assert_eq!(bytes_acked as usize, buf.len());

        Ok(())
    });

    let latency = Duration::from_millis(100);
    sim.set_link_max_message_latency("client", "server", latency);
    sim.set_link_max_message_latency("server", "client", latency);

    sim.run()?;

    // [  0ms]: Client SYN ->
    // [100ms]:             SYN received
    //                <- Server SYN/ACK
    // [200ms]: Client ACK
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    //          [Packet 1.46KB]
    // [300ms]:             Server receives ACK + data
    //                <- Server ACK
    // [400ms]: Receives ACK
    //          Flushes buffer
    //          [Packet 1B] PSH|ACK ->
    //          "Client wrote all bytes"
    // [500ms]:               Server received
    //                <- Server FIN|ACK|PSH (data: 8 bytes)
    // [600ms]: Client receives server response
    let expected_time = latency * 2 // TCP handshake -- client receives server SYN-ACK and starts sending data (2x1460 chunks of data??)
        + latency * 3 // main payload, sent in two batches since Nagle prevents us from sending a 1 byte payload
        + latency; // get server response

    let elapsed = sim.elapsed();

    assert!(
        elapsed >= expected_time && elapsed < expected_time + Duration::from_millis(50),
        "should be approx {elapsed:?} ~ {expected_time:?}",
    );

    Ok(())
}
