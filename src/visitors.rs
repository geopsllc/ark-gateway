//! Who holds the open streams, so that one visitor cannot take them all.
use axum::http::HeaderMap;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, LazyLock, Mutex};

/// Cloudflare's addresses (cloudflare.com/ips). Only from there is its visitor header believed; a
/// range missing here just makes its visitors count as one.
const CLOUDFLARE: &str = "173.245.48.0/20 103.21.244.0/22 103.22.200.0/22 103.31.4.0/22 141.101.64.0/18 108.162.192.0/18 190.93.240.0/20 188.114.96.0/20 197.234.240.0/22 198.41.128.0/17 162.158.0.0/15 104.16.0.0/13 104.24.0.0/14 172.64.0.0/13 131.0.72.0/22 2400:cb00::/32 2606:4700::/32 2803:f800::/32 2405:b500::/32 2405:8100::/32 2a06:98c0::/29 2c0f:f248::/32";
static RANGES: LazyLock<Vec<(u128, u32)>> = LazyLock::new(|| {
    let range = |s: &str| {
        let (a, n) = s.split_once('/')?;
        let a: IpAddr = a.parse().ok()?;
        Some((bits(a), n.parse::<u32>().ok()? + if a.is_ipv4() { 96 } else { 0 }))
    };
    CLOUDFLARE.split_whitespace().filter_map(range).collect()
});

fn bits(a: IpAddr) -> u128 {
    match a {
        IpAddr::V4(a) => a.to_ipv6_mapped().to_bits(),
        IpAddr::V6(a) => a.to_bits(),
    }
}
fn cloudflare(a: IpAddr) -> bool {
    RANGES.iter().any(|(net, n)| (bits(a) ^ net) >> (128 - n) == 0)
}

/// The visitor's address (an IPv6 one as its /64, which one line has to itself). A proxy next to
/// us puts the address it saw last in X-Forwarded-For; what comes before that is the client's word.
pub fn visitor(peer: IpAddr, h: &HeaderMap) -> IpAddr {
    let near = match peer.to_canonical() {
        IpAddr::V4(a) => a.is_loopback() || a.is_private(),
        IpAddr::V6(a) => a.is_loopback() || a.is_unique_local(),
    };
    let header = |name: &str| h.get_all(name).iter().next_back().and_then(|v| v.to_str().ok()).and_then(|v| v.rsplit(',').next()?.trim().parse::<IpAddr>().ok());
    let mut a = if near { header("x-forwarded-for").unwrap_or(peer) } else { peer }.to_canonical();
    if cloudflare(a) {
        a = header("cf-connecting-ip").unwrap_or(a).to_canonical();
    }
    match a {
        IpAddr::V6(a) => Ipv6Addr::from_bits(a.to_bits() >> 64 << 64).into(),
        a => a,
    }
}

#[derive(Default)]
struct Open {
    total: usize,
    peak: usize,
    by: HashMap<IpAddr, usize>,
}

pub struct Visitors {
    open: Mutex<Open>,
    pub max: usize,
    each: usize,
}

/// An open stream, counted for as long as it lives.
pub struct Slot(Arc<Visitors>, IpAddr);
impl Drop for Slot {
    fn drop(&mut self) {
        let mut o = self.0.open.lock().unwrap_or_else(|e| e.into_inner());
        o.total -= 1;
        if let Some(n) = o.by.get_mut(&self.1) {
            *n -= 1;
            if *n == 0 {
                o.by.remove(&self.1);
            }
        }
    }
}

impl Visitors {
    pub fn new(max: usize, each: usize) -> Arc<Visitors> {
        Arc::new(Visitors { open: Mutex::default(), max, each })
    }
    pub fn enter(self: &Arc<Self>, who: IpAddr) -> Option<Slot> {
        let mut o = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if o.total >= self.max || o.by.get(&who).is_some_and(|n| *n >= self.each) {
            return None;
        }
        o.total += 1;
        o.peak = o.peak.max(o.total);
        *o.by.entry(who).or_default() += 1;
        Some(Slot(self.clone(), who))
    }
    /// (open now, most at once)
    pub fn count(&self) -> (usize, usize) {
        let o = self.open.lock().unwrap_or_else(|e| e.into_inner());
        (o.total, o.peak)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from(peer: &str, headers: &[(&'static str, &str)]) -> String {
        let mut h = HeaderMap::new();
        for (k, v) in headers {
            h.append(*k, v.parse().unwrap());
        }
        visitor(peer.parse().unwrap(), &h).to_string()
    }

    #[test]
    fn finds_the_visitor_and_believes_no_forged_header() {
        let (f, c) = ("x-forwarded-for", "cf-connecting-ip");
        assert_eq!(RANGES.len(), CLOUDFLARE.split_whitespace().count());
        // through Cloudflare and the local proxy
        assert_eq!(from("127.0.0.1", &[(f, "203.0.113.7, 104.16.1.1"), (c, "203.0.113.7")]), "203.0.113.7");
        assert_eq!(from("::1", &[(f, "2606:4700::1"), (c, "2001:db8:1:2:3::4")]), "2001:db8:1:2::");
        // straight to the proxy, with made-up headers
        assert_eq!(from("127.0.0.1", &[(f, "104.16.1.1, 198.51.100.9"), (c, "203.0.113.7")]), "198.51.100.9");
        // straight to the gateway
        assert_eq!(from("198.51.100.9", &[(f, "203.0.113.7"), (c, "203.0.113.7")]), "198.51.100.9");
        assert_eq!(from("127.0.0.1", &[]), "127.0.0.1");
        assert_eq!(from("127.0.0.1", &[(f, "nonsense")]), "127.0.0.1");
        assert!(!cloudflare("8.8.8.8".parse().unwrap()) && !cloudflare("2001:db8::1".parse().unwrap()));
    }

    #[test]
    fn one_visitor_cannot_take_every_stream() {
        let (v, a, b) = (Visitors::new(3, 2), IpAddr::from([1, 1, 1, 1]), IpAddr::from([2, 2, 2, 2]));
        let mut held = vec![v.enter(a).unwrap(), v.enter(a).unwrap()];
        assert!(v.enter(a).is_none());
        held.push(v.enter(b).unwrap());
        assert!(v.enter(b).is_none(), "all taken");
        held.clear();
        assert_eq!((v.count(), v.open.lock().unwrap().by.len()), ((0, 3), 0));
        assert!(v.enter(a).is_some());
    }
}
