//! Minimal no-op `librqbit-upnp` shim. `peartube-torrent` disables UPnP port forwarding,
//! so removing the XML/SSDP/reqwest implementation saves binary size with zero behavior change.

use librqbit_dualstack_sockets::BindDevice;

#[derive(Debug, Default, Clone)]
pub struct UpnpPortForwarderOptions;

pub struct UpnpPortForwarder;

impl UpnpPortForwarder {
    pub fn new(
        _ports: Vec<u16>,
        _opts: Option<UpnpPortForwarderOptions>,
        _bind_device: Option<BindDevice>,
    ) -> anyhow::Result<Self> {
        anyhow::bail!("UPnP port forwarding is disabled in PearTube")
    }

    pub async fn run_forever(self) -> ! {
        std::future::pending().await
    }
}
