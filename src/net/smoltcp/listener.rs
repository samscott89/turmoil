use super::{with_current_smol_host, TcpStream};
use crate::{ToSocketAddrs, World, TRACING_TARGET};
use smoltcp::iface::SocketHandle;
use smoltcp::socket::tcp;
use smoltcp::wire::{IpAddress, IpEndpoint};
use std::future::{poll_fn, Future};
use std::io::{self, Error, ErrorKind};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::Mutex;

struct AtomicSocket(AtomicUsize);

impl From<SocketHandle> for AtomicSocket {
    fn from(value: SocketHandle) -> Self {
        // SAFETY: these have the exact same structure
        let inner = unsafe { std::mem::transmute::<smoltcp::iface::SocketHandle, usize>(value) };
        Self(AtomicUsize::new(inner))
    }
}

impl From<AtomicSocket> for SocketHandle {
    fn from(value: AtomicSocket) -> Self {
        let inner = value.0.load(Ordering::SeqCst);
        // SAFETY: these have the exact same structure
        unsafe { std::mem::transmute::<usize, _>(inner) }
    }
}

/// A TCP socket server, listening for connections.
///
/// All methods must be called from a host within a Turmoil simulation.
pub struct TcpListener {
    endpoint: IpEndpoint,
    local_addr: SocketAddr,
    handle: Arc<Mutex<SocketHandle>>,
}

impl TcpListener {
    /// Creates a new TcpListener, which will be bound to the specified address.
    ///
    /// The returned listener is ready for accepting connections.
    ///
    /// Binding with a port number of 0 will request that the OS assigns a port
    /// to this listener. The port allocated can be queried via the `local_addr`
    /// method.
    ///
    /// Only `0.0.0.0`, `::`, or localhost are currently supported.
    pub async fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        World::current(|world| {
            let mut addr = addr.to_socket_addr(&world.dns);
            let host = world.current_host_mut();

            // Validate address - allow unspecified, loopback, or the host's own IP
            if !addr.ip().is_unspecified() && !addr.ip().is_loopback() && addr.ip() != host.addr {
                return Err(Error::new(
                    ErrorKind::AddrNotAvailable,
                    format!(
                        "{addr} must match host IP for smoltcp (host IP is {})",
                        host.addr
                    ),
                ));
            }

            // Check IP version matches host
            if addr.is_ipv4() != host.addr.is_ipv4() {
                return Err(Error::new(
                    ErrorKind::AddrNotAvailable,
                    format!("IP version mismatch: {:?} host: {:?}", addr, host.addr),
                ));
            }

            // Assign ephemeral port if needed
            if addr.port() == 0 {
                addr.set_port(host.assign_ephemeral_port());
            }

            // Access SmolHost to create the listening socket
            let mut smol_host = host.smol_host.borrow_mut();

            // Create TCP socket with buffers
            let mut socket = smol_host.tcp_socket();

            // Convert SocketAddr to smoltcp endpoint
            // NOTE: we're taking the host's address
            // because that's what smoltcp expects
            let endpoint = match host.addr {
                IpAddr::V4(v4) => {
                    let ip = IpAddress::from(v4);
                    smoltcp::wire::IpEndpoint::new(ip, addr.port())
                }
                IpAddr::V6(v6) => {
                    let ip = IpAddress::from(v6);
                    smoltcp::wire::IpEndpoint::new(ip, addr.port())
                }
            };

            // Listen on the specified address
            socket
                .listen(endpoint)
                .map_err(|_| Error::new(ErrorKind::AddrInUse, "Address already in use"))?;

            // Add socket to the set and get its handle
            let handle = smol_host.sockets.add(socket);

            tracing::info!(target: TRACING_TARGET, ?addr, protocol = %"SMOL TCP", "Bind");

            Ok(TcpListener {
                endpoint,
                local_addr: addr,
                handle: Arc::new(Mutex::new(handle)),
            })
        })
    }

    /// Accepts a new incoming connection from this listener.
    ///
    /// This function will yield once a new TCP connection is established. When
    /// established, the corresponding [`TcpStream`] and the remote peer's
    /// address will be returned.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let mut listener_handle = self.handle.lock().await;
        // we'll have created a socket for the stream, but still not yet established
        let (stream, remote_addr, new_handle) = AcceptFuture {
            local_addr: self.local_addr,
            listener_handle: *listener_handle,
            endpoint: self.endpoint,
        }
        .await?;
        *listener_handle = new_handle;

        let local_addr = self.local_addr;
        drop(listener_handle);

        // now, wait until the stream is established
        // NOTE: technically at this point we can accept another connection
        // but we haven't implemented it that way
        poll_fn(move |cx: &mut Context<'_>| {
            with_current_smol_host(|smol_host| {
                let socket = smol_host
                    .sockets
                    .get_mut::<tcp::Socket>(stream.handle);

                // Check if there's an incoming connection ready
                // In smoltcp, when a listening socket receives a SYN, it transitions to SYN-RECEIVED
                // and then to ESTABLISHED. We check if it's active (connected).
                let state = socket.state();
                tracing::trace!(target: TRACING_TARGET, ?state, local = ?local_addr, remote=?remote_addr, "Checking stream state");

                if socket.is_active() {
                    if socket.may_recv() || socket.may_send() {
                        Poll::Ready(Ok(()))
                    } else {
                        socket.register_recv_waker(cx.waker());
                        socket.register_send_waker(cx.waker());
                        Poll::Pending
                    }
                } else {
                    Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, "connection reset")))
                }
            })
        }).await?;

        Ok((stream, remote_addr))
    }

    /// Returns the local address that this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local_addr)
    }
}

/// Future for accepting a TCP connection
struct AcceptFuture {
    local_addr: SocketAddr,
    listener_handle: SocketHandle,
    endpoint: IpEndpoint,
}

impl Future for AcceptFuture {
    type Output = io::Result<(TcpStream, SocketAddr, SocketHandle)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match with_current_smol_host(|smol_host| {
            let socket = smol_host
                .sockets
                .get_mut::<tcp::Socket>(self.listener_handle);

            // Check if there's an incoming connection ready
            // In smoltcp, when a listening socket receives a SYN, it transitions to SYN-RECEIVED
            // and then to ESTABLISHED. We check if it's active (connected).
            let state = socket.state();
            tracing::trace!(target: TRACING_TARGET, ?state, local = ?self.local_addr, "Checking listener state");

            if socket.is_active() {
                // Get the remote endpoint
                let remote_endpoint = socket
                    .remote_endpoint()
                    .ok_or_else(|| Error::other("No remote endpoint"))?;

                let remote_addr =
                    SocketAddr::new(remote_endpoint.addr.into(), remote_endpoint.port);

                // In smoltcp, the listening socket becomes the connection.
                // Create TCP socket
                let mut new_socket = smol_host.tcp_socket();

                // Listen on the specified address
                new_socket
                    .listen(self.endpoint)
                    .map_err(|_| Error::new(ErrorKind::AddrInUse, "Address already in use"))?;

                // Add socket to the set and get its handle
                let handle = self.listener_handle;
                let new_handle = smol_host.sockets.add(new_socket);
                // replace the existing listener handle with the new one
                tracing::debug!(?new_handle, "New listener created");

                // We'll keep the existing handle for the connection
                let stream = TcpStream { handle };

                tracing::debug!(target: TRACING_TARGET, src = ?self.local_addr, dst = ?remote_addr, handle=?stream.handle, "Accepted");

                Ok((stream, remote_addr, new_handle))
            } else {
                // Not ready yet, register waker
                // readable: the client sent bytes to read already
                socket.register_recv_waker(cx.waker());
                socket.register_send_waker(cx.waker());
                Err(Error::new(ErrorKind::WouldBlock, "Would block"))
            }
        }) {
            Ok(result) => Poll::Ready(Ok(result)),
            Err(e) if e.kind() == ErrorKind::WouldBlock => Poll::Pending,
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}
