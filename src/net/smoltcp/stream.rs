use super::with_current_smol_host;
use crate::{ToSocketAddrs, World, TRACING_TARGET};
use smoltcp::iface::SocketHandle;
use smoltcp::socket::tcp;
use smoltcp::wire::IpAddress;
use std::future::Future;
use std::io::{self, Error, ErrorKind};
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A TCP stream between a local and a remote socket.
///
/// All methods must be called from a host within a Turmoil simulation.
#[derive(Debug)]
pub struct TcpStream {
    pub(crate) handle: SocketHandle,
}

impl TcpStream {
    /// Opens a TCP connection to a remote host.
    ///
    /// `addr` is an address of the remote host. Anything which implements
    /// the [`ToSocketAddrs`] trait can be supplied as the address.
    pub async fn connect<A: ToSocketAddrs + Unpin>(addr: A) -> io::Result<Self> {
        // Create a new socket for connecting
        let (handle, remote_addr) = World::current(|world| {
            let remote_addr = addr.to_socket_addr(&world.dns);
            let host = world.current_host_mut();

            // Assign ephemeral local port
            let local_port = host.assign_ephemeral_port();
            let local_ip = host.addr;

            // Access SmolHost to create the socket
            let mut smol_host = host.smol_host.borrow_mut();

            // Create TCP socket
            let mut socket = smol_host.tcp_socket();

            // Convert remote SocketAddr to smoltcp endpoint
            let remote_endpoint = match remote_addr {
                SocketAddr::V4(v4) => {
                    let ip = IpAddress::from(*v4.ip());
                    smoltcp::wire::IpEndpoint::new(ip, v4.port())
                }
                SocketAddr::V6(v6) => {
                    let ip = IpAddress::from(*v6.ip());
                    smoltcp::wire::IpEndpoint::new(ip, v6.port())
                }
            };

            // Convert local address to smoltcp endpoint
            let local_endpoint = match local_ip {
                std::net::IpAddr::V4(v4) => {
                    let ip = IpAddress::from(v4);
                    smoltcp::wire::IpEndpoint::new(ip, local_port)
                }
                std::net::IpAddr::V6(v6) => {
                    let ip = IpAddress::from(v6);
                    smoltcp::wire::IpEndpoint::new(ip, local_port)
                }
            };

            // Initiate connection
            let cx = smol_host.iface.context();
            socket
                .connect(cx, remote_endpoint, local_endpoint)
                .map_err(|e| Error::other(format!("Connect failed: {:?}", e)))?;

            // Add socket to the set and get its handle
            let handle = smol_host.sockets.add(socket);

            tracing::trace!(target: TRACING_TARGET, local = ?local_endpoint, remote = ?remote_endpoint, protocol = %"SMOL TCP", "Connect initiated");

            Ok::<_, std::io::Error>((handle, remote_addr))
        })?;

        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            ConnectFuture {
                handle,
                remote_addr,
            },
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connection timeout"))?
    }

    pub fn set_nodelay(&self) {
        with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            socket.set_nagle_enabled(false);
        });
    }

    /// Gracefully closes the TCP connection.
    ///
    /// This initiates the FIN sequence and waits for the connection to be fully closed.
    /// The stream is consumed by this method.
    pub async fn close(self) -> io::Result<()> {
        CloseFuture {
            handle: self.handle,
            initiated: false,
        }
        .await
    }

    /// Immediately aborts the TCP connection without a graceful shutdown.
    ///
    /// This immediately removes the socket and should _not_ cleanly close
    /// the connection and therefore does not send FIN.
    pub fn abort(self) {
        let _ = with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            socket.abort();
            Ok::<_, io::Error>(())
        });
    }
}

/// Future for establishing a TCP connection
struct ConnectFuture {
    handle: SocketHandle,
    remote_addr: SocketAddr,
}

impl Future for ConnectFuture {
    type Output = io::Result<TcpStream>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let remote_addr = self.remote_addr;

        with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);

            let state = socket.state();
            tracing::trace!(target: TRACING_TARGET, ?state, remote = ?remote_addr, "Checking connection state");

            // Check socket state - only consider Established as connected
            if socket.state() == tcp::State::Established {
                // Connection established
                tracing::trace!(target: TRACING_TARGET, remote = ?remote_addr, protocol = %"SMOL TCP", "Connected");
                Poll::Ready(Ok(TcpStream {
                    handle: self.handle,
                }))
            } else if socket.state() == tcp::State::Closed || socket.state() == tcp::State::TimeWait
            {
                // Connection failed
                Poll::Ready(Err(Error::new(
                    ErrorKind::ConnectionRefused,
                    format!("Connection refused or closed, state: {:?}", state),
                )))
            } else {
                // Still connecting, register waker for both read and write
                // We need to wake up when we receive the SYN-ACK (readable) or can send more (writable)
                socket.register_recv_waker(cx.waker());
                socket.register_send_waker(cx.waker());
                // Err(Error::new(ErrorKind::WouldBlock, "Would block"))
                Poll::Pending
            }
        })
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            tracing::trace!(
                can_recv = socket.can_recv(),
                state = ?socket.state(),
                handle=?self.handle,
                remote_win_len=?debug_extract_attr(socket, "remote_win_len"),
                remote_last_win=?debug_extract_attr(socket, "remote_last_win"),
                nagle=?debug_extract_attr(socket, "nagle"),
                "poll_read",
            );
            // Check if we can receive data
            if socket.can_recv() {
                // Read data into the buffer
                let bytes_read = socket
                    .recv_slice(buf.initialize_unfilled())
                    .map_err(|_| Error::other("recv_slice failed"))?;

                if bytes_read == 0 {
                    // Socket is closed
                    Ok(0)
                } else {
                    buf.advance(bytes_read);
                    Ok(bytes_read)
                }
            } else if !socket.may_recv() {
                // Socket is closed and no more data to read
                Ok(0)
            } else {
                // Not ready yet, register waker
                socket.register_recv_waker(cx.waker());
                Err(Error::new(ErrorKind::WouldBlock, "Would block"))
            }
        }) {
            Ok(0) => Poll::Ready(Ok(())), // EOF
            Ok(_) => Poll::Ready(Ok(())), // Data read successfully
            Err(e) if e.kind() == ErrorKind::WouldBlock => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

fn debug_extract_attr(socket: &tcp::Socket, attr: &str) -> Option<String> {
    let debug_format = format!("{socket:?}");
    let attr_start = debug_format.find(attr)?;
    let attr_start = attr_start + attr.len() + 2;
    let start = &debug_format[attr_start..];
    let attr_end = start.find(", ");
    if let Some(end) = attr_end {
        Some(start[..end].to_string())
    } else {
        Some(start.to_string())
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            tracing::trace!(
                can_send = socket.can_send(),
                state = ?socket.state(),
                handle=?self.handle,
                remote_win_len=?debug_extract_attr(socket, "remote_win_len"),
                remote_last_win=?debug_extract_attr(socket, "remote_last_win"),
                nagle=?debug_extract_attr(socket, "nagle"),
                "poll_write",
            );

            // Check if we can send data
            if socket.can_send() {
                // Write data to the socket
                let before = socket.send_queue();
                let bytes_written = socket
                    .send_slice(buf)
                    .map_err(|_| Error::other("send_slice failed"))?;
                let after = socket.send_queue();
                tracing::trace!(capacity_before=%before, capacity_after=%after, "poll_write: bytes written: {bytes_written}");
                Ok(bytes_written)
            } else {
                // Send buffer is full (backpressure), register waker
                socket.register_send_waker(cx.waker());
                Err(Error::new(ErrorKind::WouldBlock, "Would block"))
            }
        }) {
            Ok(bytes_written) => Poll::Ready(Ok(bytes_written)),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            if !socket.is_active() {
                Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "connection closed",
                )))
            } else if socket.send_queue() > 0 {
                socket.register_send_waker(cx.waker());

                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        })
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Graceful shutdown is handled by the close() method or Drop
        // This is called by AsyncWriteExt::shutdown(), which we don't need to implement separately
        Poll::Ready(Ok(()))
    }
}

/// Future for gracefully closing a TCP connection
struct CloseFuture {
    handle: SocketHandle,
    initiated: bool,
}

impl Future for CloseFuture {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match with_current_smol_host(|smol_host| {
            let socket = smol_host.sockets.get_mut::<tcp::Socket>(self.handle);
            if !socket.is_active() {
                // already closed
                // Remove the socket from the set
                smol_host.sockets.remove(self.handle);
                return Ok(());
            }

            // On first poll, initiate the close
            if !self.initiated {
                socket.close();
                self.initiated = true;
                tracing::trace!(target: TRACING_TARGET, handle = ?self.handle, "Initiated graceful close");
            }

            // Check if the connection is fully closed
            let state = socket.state();
            if state == tcp::State::Closed || state == tcp::State::TimeWait {
                tracing::trace!(target: TRACING_TARGET, handle = ?self.handle, ?state, "Connection closed");
                // Remove the socket from the set
                smol_host.sockets.remove(self.handle);

                Ok(())
            } else {
                // Still closing, register waker for both interests
                // State changes can be triggered by either sending FIN or receiving ACK
                socket.register_recv_waker(cx.waker());
                socket.register_send_waker(cx.waker());
                Err(Error::new(ErrorKind::WouldBlock, "Would block"))
            }
        }) {
            Ok(()) => Poll::Ready(Ok(())),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

/// Implement Drop to gracefully close the connection
impl Drop for TcpStream {
    fn drop(&mut self) {
        // Spawn a background task to complete the graceful close
        // This allows the FIN-ACK handshake to complete without blocking the caller
        let handle = self.handle;

        // Try to spawn the close task in the current runtime context
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move {
                // Create a close future and await it
                let close_future = CloseFuture {
                    handle,
                    initiated: false,
                };

                // Ignore errors - if we're outside the simulation context, that's fine
                let _ = close_future.await;
            });
        } else {
            // No runtime available, just initiate close without waiting
            // NOTE: this is normal to hit, e.g. when the simulation completes
            tracing::trace!("no tokio runtime available -- cannot close socket gracefully");
        }
    }
}
