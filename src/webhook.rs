use anyhow::{Result, bail, ensure};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use url::{Host, Url};

pub(crate) fn parse_url(value: &str) -> Result<Url> {
    let url = Url::parse(value).map_err(|_| anyhow::anyhow!("webhook_url is not a valid URL"))?;
    ensure!(matches!(url.scheme(), "http" | "https") && url.host().is_some(), "webhook_url must be an http(s) URL");
    ensure!(url.username().is_empty() && url.password().is_none(), "webhook_url must not contain credentials");
    Ok(url)
}

pub(crate) fn host_key(value: &str) -> Result<String> {
    Ok(parse_url(value)?.host_str().unwrap_or_default().trim_end_matches('.').to_string())
}

pub(crate) fn check_ip(ip: IpAddr) -> Result<()> {
    let allowed = match ip {
        IpAddr::V4(ip) => public_v4(ip),
        IpAddr::V6(ip) => ip.to_ipv4_mapped().map_or_else(|| public_v6(ip), public_v4),
    };
    ensure!(allowed, "webhook destination must use a public IP address (set ALLOW_PRIVATE_WEBHOOKS=true only for local development)");
    Ok(())
}

fn public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(a == 0
        || a >= 224
        || ip.is_private()
        || ip.is_loopback()
        || ip.is_link_local()
        || ip.is_documentation()
        || (a == 100 && (64..=127).contains(&b))
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && matches!(b, 18 | 19)))
}

fn public_v6(ip: Ipv6Addr) -> bool {
    let [a, b, ..] = ip.segments();
    (0x2000..=0x3fff).contains(&a) && !(a == 0x2001 && (b < 0x0200 || b == 0x0db8)) && a != 0x2002 && !(a == 0x3fff && b < 0x1000)
}

pub(crate) fn check_literal(url: &Url) -> Result<()> {
    match url.host() {
        Some(Host::Ipv4(ip)) => check_ip(ip.into()),
        Some(Host::Ipv6(ip)) => check_ip(ip.into()),
        _ => Ok(()),
    }
}

async fn public_addresses(host: &str) -> Result<Vec<SocketAddr>> {
    let addresses: Vec<_> = tokio::net::lookup_host((host, 0)).await?.collect();
    if addresses.is_empty() {
        bail!("webhook hostname returned no addresses");
    }
    for address in &addresses {
        check_ip(address.ip())?;
    }
    Ok(addresses)
}

pub(crate) async fn validate_host(url: &Url) -> Result<()> {
    check_literal(url)?;
    if let Some(Host::Domain(host)) = url.host() {
        public_addresses(host).await?;
    }
    Ok(())
}

/// The HTTP connector uses only the addresses this resolver checked.
pub(crate) struct PublicDns;

impl Resolve for PublicDns {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses = public_addresses(name.as_str()).await?;
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}
