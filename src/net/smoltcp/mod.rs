use rand::RngCore;
use smoltcp::iface::{Config, Interface, SocketSet};
use smoltcp::socket::tcp;
use smoltcp::time::Instant;
use smoltcp::wire::{IpAddress, IpCidr};
use std::net::{IpAddr, SocketAddr};

mod device;
mod listener;
mod stream;

pub use listener::TcpListener;
pub use stream::TcpStream;

use crate::net::smoltcp::device::VirtualDevice;
use crate::top::Topology;
use crate::Protocol;

/// Represents the entire network stack for a single simulated host.
pub struct SmolHost {
    iface: Interface,
    device: VirtualDevice,
    sockets: SocketSet<'static>,
    start_time: Instant,
    tcp_capacity: usize,
}

impl SmolHost {
    /// Creates a new SmolHost with the specified IP address.
    pub(crate) fn new(
        ip_addr: std::net::IpAddr,
        start_time: std::time::Duration,
        tcp_capacity: usize,
    ) -> Self {
        let mut device = VirtualDevice::new();

        // For IP medium, we don't need a hardware address
        let config = Config::new(smoltcp::wire::HardwareAddress::Ip);

        let start_time = Instant::from_millis(start_time.as_millis() as i64);
        let mut iface = Interface::new(config, &mut device, start_time);

        // Configure the interface with the host's IP address + loopback address
        iface.update_ip_addrs(|ip_addrs| {
            let smol_ip = match ip_addr {
                std::net::IpAddr::V4(ipv4) => IpAddress::from(ipv4),
                std::net::IpAddr::V6(ipv6) => IpAddress::from(ipv6),
            };
            ip_addrs.push(IpCidr::new(smol_ip, 24)).unwrap();
            ip_addrs
                .push(IpCidr::new(IpAddress::Ipv4("0.0.0.0".parse().unwrap()), 24))
                .unwrap();
            tracing::trace!("SmolHost configured with IP: {:?}/{}", smol_ip, 24);
        });

        let sockets = SocketSet::new(vec![]);

        Self {
            iface,
            device,
            sockets,
            tcp_capacity,
            // start fake timer at 0
            start_time: Instant::ZERO,
        }
    }

    pub(crate) fn receive_from_network(
        &mut self,
        _src: SocketAddr,
        _dst: SocketAddr,
        frame: Vec<u8>,
    ) {
        // NOTE: the internal TCP stack will handle putting the src/dst payload on the right socket
        // since the frame itself should be an IPv4 payload with address information
        self.device.recv_frame(frame);
    }

    pub(crate) fn tcp_socket(&self) -> tcp::Socket<'static> {
        let rx_buffer = tcp::SocketBuffer::new(vec![0; self.tcp_capacity]);
        let tx_buffer = tcp::SocketBuffer::new(vec![0; self.tcp_capacity]);
        let mut socket = tcp::Socket::new(rx_buffer, tx_buffer);
        socket.set_nagle_enabled(false);
        socket
    }

    pub(crate) fn tick(
        &mut self,
        src_ip: IpAddr,
        elapsed: std::time::Duration,
        rng: &mut Box<dyn RngCore>,
        network: &mut Topology,
    ) {
        // Destructure to get separate mutable references
        let SmolHost {
            ref mut iface,
            ref mut device,
            ref mut sockets,
            start_time,
            ..
        } = self;
        let src_addr = SocketAddr::new(src_ip, 0);
        // Poll the interface -- handle a single message so that the
        // underlying task has a chance to read from the socket and empty the buffer
        // before we do the next one
        iface.poll(*start_time + elapsed.into(), device, sockets);

        // Drain the tx_buffer
        while let Some((dst_addr, packet)) = device.transmit_next() {
            let _ = network.enqueue_message(rng, src_addr, dst_addr, Protocol::Smol(packet));
        }
    }
}

/// Helper function to access the current host's SmolHost
pub(crate) fn with_current_smol_host<F, R>(f: F) -> R
where
    F: FnOnce(&mut SmolHost) -> R,
{
    crate::World::current(|world| {
        let host = world.current_host_mut();
        let _ = tracing::info_span!("node", name=%host.nodename).entered();
        let mut smol_host = host.smol_host.borrow_mut();
        f(&mut smol_host)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_smol_host_creation() {
        // Test that we can create a SmolHost with an IP address
        let ip = std::net::IpAddr::V4(std::net::Ipv4Addr::new(192, 168, 1, 1));
        let _host = SmolHost::new(ip, std::time::Duration::ZERO, 4096);
    }
}
