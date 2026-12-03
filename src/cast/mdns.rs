//! mDNS advertising and discovery for `peartube-cast`, ported from `refreshMdns` and
//! `refreshBrowse` in `src/cast.js`.
//!
//! A receiver advertises the node's LAN endpoint: `v=2` marks a build that answers the cast
//! channel, and `lp` is the LAN DHT port a sender dials or joins. The port in the service record
//! is that same LAN DHT port; there is no receiver HTTP port on the LAN any more.

use mdns_sd::RecvTimeoutError;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

use super::CAST_SERVICE_TYPE;
use super::records::DiscoveredReceiver;
use super::traits::LanAddress;

/// `_peartube-cast._tcp.local.`
pub fn service_type() -> String {
    format!("_{CAST_SERVICE_TYPE}._tcp.local.")
}

/// What `advertise` publishes.
#[derive(Debug, Clone)]
pub struct AdvertiseInfo {
    /// Instance name, `<name, cut> (<deviceId[0..6]>-<nonce>)` as the app builds it.
    pub name: String,
    pub host: IpAddr,
    pub port: u16,
    pub txt: Vec<(String, String)>,
}

/// A live advertisement; dropping it unregisters the service.
pub struct AdvertiseHandle {
    daemon: ServiceDaemon,
    fullname: String,
}

impl AdvertiseHandle {
    pub fn fullname(&self) -> &str {
        &self.fullname
    }

    /// `adHandle.stop()`.
    pub fn stop(&self) {
        let _ = self.daemon.unregister(&self.fullname);
    }
}

impl Drop for AdvertiseHandle {
    fn drop(&mut self) {
        self.stop();
        let _ = self.daemon.shutdown();
    }
}

/// The TXT record `refreshMdns` publishes.
pub fn advertisement_txt(
    device_id: &str,
    name: &str,
    host: Option<&str>,
    public_key: &str,
    lan_port: u16,
    open_auth: bool,
) -> Vec<(String, String)> {
    vec![
        ("proto".to_owned(), CAST_SERVICE_TYPE.to_owned()),
        ("v".to_owned(), "3".to_owned()),
        ("id".to_owned(), device_id.to_owned()),
        ("name".to_owned(), name.to_owned()),
        (
            "h".to_owned(),
            host.filter(|h| !h.is_empty())
                .unwrap_or("127.0.0.1")
                .to_owned(),
        ),
        ("pk".to_owned(), public_key.to_owned()),
        ("lp".to_owned(), lan_port.to_string()),
        (
            "auth".to_owned(),
            if open_auth { "open" } else { "code" }.to_owned(),
        ),
    ]
}

/// A DNS label holds at most 63 bytes; a packet with a longer one cannot be decoded.
const MAX_LABEL_BYTES: usize = 63;
/// The app keeps `identity.name.slice(0, 16)`: 16 UTF-16 units, which are 48 bytes at most.
const NAME_UTF16_UNITS: usize = 16;

/// The instance name of one advertisement, as the app builds it: the start of the display name,
/// then ` (<deviceId[0..6]>-<nonce>)`. The nonce (`lan::ad_nonce`) gives every advertisement a
/// name that none had before, so a receiver that restarts is not taken for its old record. The
/// name part is cut at a character boundary to 16 UTF-16 units and to the bytes that the label
/// has left. Senders show the full name from the TXT record.
pub fn instance_name(name: &str, device_id: &str, nonce: &str) -> String {
    let short: String = device_id.chars().take(6).collect();
    let suffix = format!(" ({short}-{nonce})");
    let max_bytes = MAX_LABEL_BYTES.saturating_sub(suffix.len());
    let mut prefix = String::new();
    let mut units = 0;
    for character in name.chars() {
        units += character.len_utf16();
        if units > NAME_UTF16_UNITS || prefix.len() + character.len_utf8() > max_bytes {
            break;
        }
        prefix.push(character);
    }
    format!("{prefix}{suffix}")
}

/// `refreshMdns`: publish the receiver, replacing any previous advertisement.
pub fn advertise(info: AdvertiseInfo) -> Result<AdvertiseHandle, String> {
    let daemon = ServiceDaemon::new().map_err(|err| err.to_string())?;
    let _ = daemon.set_ip_check_interval(60);
    let txt: Vec<(&str, &str)> = info
        .txt
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let host = format!(
        "{}.local.",
        match info.host {
            IpAddr::V4(v4) => v4.to_string().replace('.', "-"),
            IpAddr::V6(v6) => v6.to_string(),
        }
    );
    let mut service = ServiceInfo::new(
        &service_type(),
        &info.name,
        &host,
        info.host,
        info.port,
        &txt[..],
    )
    .map_err(|err| err.to_string())?;
    // The app publishes without probing, and probing would rename the instance.
    service.set_requires_probe(false);
    let fullname = service.get_fullname().to_string();
    daemon.register(service).map_err(|err| err.to_string())?;
    Ok(AdvertiseHandle { daemon, fullname })
}

/// One resolved service, as the browse sink sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowsedService {
    /// Instance name as advertised (`<name, cut> (<deviceId[0..6]>-<nonce>)`).
    pub name: String,
    /// Full mDNS name, the only key `ServiceRemoved` carries.
    pub fullname: String,
    pub port: u16,
    pub addresses: Vec<IpAddr>,
    pub txt: Vec<(String, String)>,
}

impl BrowsedService {
    fn txt_value(&self, key: &str) -> Option<&str> {
        self.txt
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v.as_str())
    }

    /// `onService`'s record, or `None` for a service that is not a usable receiver.
    pub fn to_discovered(&self) -> Option<DiscoveredReceiver> {
        if self
            .txt_value("proto")
            .is_some_and(|p| p != CAST_SERVICE_TYPE)
        {
            return None;
        }
        let txt = |key: &str| self.txt_value(key).map(str::to_owned).unwrap_or_default();
        let id = {
            let txt_id = txt("id");
            if txt_id.trim().is_empty() {
                txt("pk")
            } else {
                txt_id
            }
        };
        let id = id.trim().to_owned();
        if id.is_empty() {
            return None;
        }
        let txt_host = txt("h");
        let addr = txt_host.parse::<std::net::Ipv4Addr>().ok().or_else(|| {
            self.addresses.iter().find_map(|ip| match ip {
                IpAddr::V4(v4) => Some(*v4),
                IpAddr::V6(_) => None,
            })
        })?;
        let public_key = txt("pk").to_lowercase();
        let lan_port: u16 = txt("lp").parse().unwrap_or(0);
        let host = addr.to_string();
        let lan_host = host.clone();
        let name = txt("name");
        let instance = self
            .fullname
            .split('.')
            .next()
            .unwrap_or(self.name.as_str())
            .to_owned();
        Some(DiscoveredReceiver {
            id,
            name: crate::protocol::clean_name(
                Some(if name.is_empty() { &instance } else { &name }),
                "PearTube TV",
            ),
            lan: if lan_port > 0 {
                Some(LanAddress {
                    host: lan_host,
                    port: lan_port,
                })
            } else {
                None
            },
            host,
            public_key: if crate::protocol::is_hex64(&public_key) {
                public_key
            } else {
                String::new()
            },
            auth: if txt("auth") == "open" {
                "open"
            } else {
                "code"
            }
            .to_owned(),
            current: txt("v") == "3",
        })
    }
}

type ServiceSink = Arc<dyn Fn(BrowsedService) + Send + Sync>;
type NameSink = Arc<dyn Fn(String) + Send + Sync>;

/// A running browse; dropping it stops the query.
pub struct BrowseHandle {
    daemon: ServiceDaemon,
    ty: String,
    stopped: std::sync::atomic::AtomicBool,
}

impl BrowseHandle {
    /// `browseHandle.stop()`.
    pub fn stop(&self) {
        if self.stopped.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let _ = self.daemon.stop_browse(&self.ty);
        let _ = self.daemon.shutdown();
    }
}

impl Drop for BrowseHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// `refreshBrowse`: browse the cast service and report every resolution.
pub fn browse(on_up: ServiceSink, on_down: Option<NameSink>) -> Result<BrowseHandle, String> {
    let daemon = ServiceDaemon::new().map_err(|err| err.to_string())?;
    let _ = daemon.set_ip_check_interval(60);
    let ty = service_type();
    let receiver = daemon.browse(&ty).map_err(|err| err.to_string())?;
    std::thread::spawn(move || {
        loop {
            match receiver.recv_timeout(Duration::from_secs(1)) {
                Ok(event) => match event {
                    ServiceEvent::ServiceResolved(info) => {
                        let service = BrowsedService {
                            name: info
                                .get_fullname()
                                .split('.')
                                .next()
                                .unwrap_or_default()
                                .to_owned(),
                            fullname: info.get_fullname().to_owned(),
                            port: info.get_port(),
                            addresses: info
                                .get_addresses()
                                .iter()
                                .map(|a| a.to_ip_addr())
                                .collect(),
                            txt: info
                                .get_properties()
                                .iter()
                                .map(|p| (p.key().to_owned(), p.val_str().to_owned()))
                                .collect(),
                        };
                        on_up(service);
                    }
                    ServiceEvent::ServiceRemoved(_ty, fullname) => {
                        if let Some(sink) = on_down.as_ref() {
                            sink(fullname);
                        }
                    }
                    _ => {}
                },
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    });
    Ok(BrowseHandle {
        daemon,
        ty,
        stopped: std::sync::atomic::AtomicBool::new(false),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn service(txt: &[(&str, &str)], port: u16, addresses: Vec<IpAddr>) -> BrowsedService {
        BrowsedService {
            name: "TV (dev123)".into(),
            fullname: "TV (dev123)._peartube-cast._tcp.local.".into(),
            port,
            addresses,
            txt: txt
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        }
    }

    #[test]
    fn a_v3_advert_names_the_lan_port() {
        let txt = advertisement_txt(
            "dev1",
            "TV",
            Some("192.168.1.5"),
            "a".repeat(64).as_str(),
            40123,
            false,
        );
        let keys: Vec<&str> = txt.iter().map(|(k, _)| k.as_str()).collect();
        assert!(keys.contains(&"lp"));
        assert!(!keys.contains(&"p2p"));
        assert_eq!(
            txt.iter().find(|(k, _)| k == "v").map(|(_, v)| v.as_str()),
            Some("3")
        );
        let discovered = service(
            &txt.iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect::<Vec<_>>(),
            40123,
            vec![],
        )
        .to_discovered()
        .expect("record");
        assert_eq!(discovered.id, "dev1");
        assert_eq!(discovered.host, "192.168.1.5");
        assert!(discovered.current);
        assert_eq!(
            discovered.lan,
            Some(LanAddress {
                host: "192.168.1.5".to_owned(),
                port: 40123
            })
        );
        assert_eq!(discovered.auth, "code");
    }

    #[test]
    fn a_v1_receiver_is_discovered_but_not_current() {
        let s = service(
            &[("proto", "peartube-cast"), ("id", "old"), ("v", "1")],
            8176,
            vec![IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 9))],
        );
        let discovered = s.to_discovered().expect("record");
        assert!(!discovered.current);
        assert_eq!(discovered.lan, None, "v1 has no LAN DHT port to dial");
    }

    #[test]
    fn a_v2_receiver_is_not_current_even_with_a_lan_port() {
        let s = service(
            &[
                ("proto", "peartube-cast"),
                ("id", "old"),
                ("v", "2"),
                ("h", "192.168.1.5"),
                ("lp", "40123"),
            ],
            40123,
            vec![],
        );
        assert!(!s.to_discovered().unwrap().current);
    }

    #[test]
    fn a_foreign_service_is_ignored() {
        let s = service(&[("proto", "hyperdht-mdns"), ("id", "x")], 1, vec![]);
        assert!(s.to_discovered().is_none());
    }

    #[test]
    fn the_host_falls_back_to_a_resolved_ipv4() {
        let s = service(
            &[("proto", "peartube-cast"), ("id", "x"), ("v", "2")],
            8176,
            vec!["fe80::1".parse().unwrap(), "10.0.0.4".parse().unwrap()],
        );
        assert_eq!(s.to_discovered().unwrap().host, "10.0.0.4");
    }

    #[test]
    fn the_name_falls_back_to_the_instance_label() {
        let s = service(
            &[("proto", "peartube-cast"), ("id", "x")],
            1,
            vec!["10.0.0.4".parse().unwrap()],
        );
        assert_eq!(s.to_discovered().unwrap().name, "TV (dev123)");
    }

    #[test]
    fn the_label_keeps_sixteen_utf16_units_of_whole_characters() {
        let id = "0123456789abcdef";
        let nonce = "k3x";
        assert_eq!(
            instance_name("Kitchen TV", id, nonce),
            "Kitchen TV (012345-k3x)"
        );
        assert_eq!(
            instance_name("The Very Long Living Room Television", id, nonce),
            "The Very Long Li (012345-k3x)"
        );
        assert_eq!(
            instance_name(&"📺".repeat(16), id, nonce),
            format!("{} (012345-k3x)", "📺".repeat(8))
        );
        assert_eq!(
            instance_name("ABCDEFGHIJKLMNO😀", id, nonce),
            "ABCDEFGHIJKLMNO (012345-k3x)"
        );
        let han = instance_name(&"漢".repeat(20), id, nonce);
        assert_eq!(han, format!("{} (012345-k3x)", "漢".repeat(16)));
        assert_eq!(han.len(), 61);
    }
}
