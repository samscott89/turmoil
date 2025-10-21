use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
};

use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
};

/// A virtual network device that queues Ethernet frames for transmission and reception.
///
/// NOTE: the buffers currently have unlimited capacity.
/// All capacity constraints are implemented at the TCP layer instead
pub struct VirtualDevice {
    rx_buffer: VecDeque<Vec<u8>>,
    tx_buffer: VecDeque<Vec<u8>>,
}

impl VirtualDevice {
    pub fn new() -> Self {
        Self {
            rx_buffer: VecDeque::new(),
            tx_buffer: VecDeque::new(),
        }
    }

    pub fn recv_frame(&mut self, frame: Vec<u8>) {
        tracing::trace!(
            frame_len = frame.len(),
            rx_buffer_len = self.rx_buffer.len(),
            "Pushing frame to rx_buffer"
        );
        self.rx_buffer.push_back(frame);
    }

    pub fn transmit_next(&mut self) -> Option<(SocketAddr, Vec<u8>)> {
        while let Some(packet) = self.tx_buffer.pop_front() {
            // For IP medium, these are raw IP packets
            // Parse the IP header to get the destination
            if packet.len() < 20 {
                // Packet too short for IPv4 header
                tracing::trace!(len = packet.len(), "Packet too short, skipping");
                continue;
            }

            // Parse destination IP from IP header (bytes 16-19 for IPv4)
            let version = packet[0] >> 4;

            if version == 4 {
                // IPv4
                let dst_ip_bytes = [packet[16], packet[17], packet[18], packet[19]];
                let dst_ip = IpAddr::V4(std::net::Ipv4Addr::from(dst_ip_bytes));

                tracing::trace!(?dst_ip, packet_len = packet.len(), "Routing IP packet");

                // Extract the destination host
                // NOTE: we send all packets to port 0
                // because we have a single virtual IP link and we rely on
                // smoltcp to handle mapping payloads to sockets
                let dst_addr = SocketAddr::new(dst_ip, 0);
                return Some((dst_addr, packet));
            } else {
                // IPv6 or other - skip for now
                tracing::trace!(version, "Unsupported IP version");
            }
        }

        None
    }
}

pub struct RxTokenImpl {
    buffer: Vec<u8>,
}

impl RxToken for RxTokenImpl {
    fn consume<R, F>(self, f: F) -> R
    where
        F: FnOnce(&[u8]) -> R,
    {
        f(&self.buffer)
    }
}

pub struct TxTokenImpl<'a> {
    tx_buffer: &'a mut VecDeque<Vec<u8>>,
}

impl<'a> TxToken for TxTokenImpl<'a> {
    fn consume<R, F>(self, len: usize, f: F) -> R
    where
        F: FnOnce(&mut [u8]) -> R,
    {
        let mut buffer = vec![0u8; len];
        let result = f(&mut buffer);
        self.tx_buffer.push_back(buffer);
        result
    }
}

impl Device for VirtualDevice {
    type RxToken<'a> = RxTokenImpl;
    type TxToken<'a> = TxTokenImpl<'a>;

    fn receive(&mut self, _timestamp: Instant) -> Option<(Self::RxToken<'_>, Self::TxToken<'_>)> {
        self.rx_buffer.pop_front().map(|buffer| {
            let rx = RxTokenImpl { buffer };
            let tx = TxTokenImpl {
                tx_buffer: &mut self.tx_buffer,
            };
            (rx, tx)
        })
    }

    fn transmit(&mut self, _timestamp: Instant) -> Option<Self::TxToken<'_>> {
        Some(TxTokenImpl {
            tx_buffer: &mut self.tx_buffer,
        })
    }

    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.max_transmission_unit = 1500;
        // we simulate packets going directly over IP
        caps.medium = Medium::Ip;
        caps
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_virtual_device_creation() {
        // Test that we can create a VirtualDevice
        let device = VirtualDevice::new();

        // Verify device capabilities
        let caps = device.capabilities();
        assert_eq!(caps.max_transmission_unit, 1500);
        assert_eq!(caps.medium, Medium::Ip);
    }

    #[test]
    fn test_virtual_device_transmit() {
        // Test that we can get a transmit token
        let mut device = VirtualDevice::new();
        let tx_token = device.transmit(Instant::ZERO);

        assert!(tx_token.is_some());

        // Use the token to transmit some data
        if let Some(token) = tx_token {
            token.consume(64, |buffer| {
                // Write some test data
                buffer[0] = 0xFF;
                buffer[1] = 0xAA;
            });
        }

        // Verify the data was queued in tx_buffer
        assert_eq!(device.tx_buffer.len(), 1);
        assert_eq!(device.tx_buffer[0].len(), 64);
        assert_eq!(device.tx_buffer[0][0], 0xFF);
        assert_eq!(device.tx_buffer[0][1], 0xAA);
    }

    #[test]
    fn test_virtual_device_receive() {
        // Test that we can receive data
        let mut device = VirtualDevice::new();

        // Initially, there should be no data to receive
        assert!(device.receive(Instant::ZERO).is_none());

        // Add some data to the rx_buffer
        let test_frame = vec![0x12, 0x34, 0x56, 0x78];
        device.rx_buffer.push_back(test_frame.clone());

        // Now we should be able to receive
        let result = device.receive(Instant::ZERO);
        assert!(result.is_some());

        if let Some((rx_token, _tx_token)) = result {
            rx_token.consume(|buffer| {
                assert_eq!(buffer.len(), 4);
                assert_eq!(buffer[0], 0x12);
                assert_eq!(buffer[1], 0x34);
                assert_eq!(buffer[2], 0x56);
                assert_eq!(buffer[3], 0x78);
            });
        }
    }
}
