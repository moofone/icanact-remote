use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Address-level SSRF/bogon filtering used by peer discovery and gossip ingestion.
///
/// This is intentionally allocation-free and cheap (pure IP checks).
#[inline]
pub(crate) fn is_safe_to_dial(
    addr: &SocketAddr,
    allow_private: bool,
    allow_loopback: bool,
    allow_link_local: bool,
) -> bool {
    if addr.port() == 0 {
        return false;
    }
    match addr.ip() {
        IpAddr::V4(ipv4) => is_safe_ipv4(&ipv4, allow_private, allow_loopback, allow_link_local),
        IpAddr::V6(ipv6) => is_safe_ipv6(&ipv6, allow_private, allow_loopback, allow_link_local),
    }
}

#[inline]
fn is_safe_ipv4(
    ipv4: &Ipv4Addr,
    allow_private: bool,
    allow_loopback: bool,
    allow_link_local: bool,
) -> bool {
    let octets = ipv4.octets();

    // "This network" (0.0.0.0/8, RFC 1122 / RFC 6890): covers both 0.0.0.0
    // unspecified and 0.0.0.1..0.255.255.255, which route to localhost on
    // Linux/macOS.
    if octets[0] == 0 {
        return false;
    }

    // Loopback (127.0.0.0/8)
    if ipv4.is_loopback() && !allow_loopback {
        return false;
    }

    // Link-local (169.254.0.0/16)
    if ipv4.is_link_local() && !allow_link_local {
        return false;
    }

    // Private (RFC 1918) and Shared / CGNAT (100.64.0.0/10, RFC 6598)
    let is_cgnat = octets[0] == 100 && (octets[1] & 0xc0) == 64;
    if (ipv4.is_private() || is_cgnat) && !allow_private {
        return false;
    }

    // IETF Protocol Assignments (192.0.0.0/24, RFC 6890)
    if octets[0] == 192 && octets[1] == 0 && octets[2] == 0 {
        return false;
    }

    // Benchmarking (198.18.0.0/15, RFC 2544)
    if octets[0] == 198 && (octets[1] & 0xfe) == 18 {
        return false;
    }

    // Multicast (224.0.0.0/4) is never a valid unicast peer target.
    if ipv4.is_multicast() {
        return false;
    }

    // Reserved Class E (240.0.0.0/4, including 255.255.255.255 broadcast)
    if octets[0] >= 240 {
        return false;
    }

    // Documentation ranges (RFC 5737)
    if ipv4.is_documentation() {
        return false;
    }

    true
}

#[inline]
fn is_safe_ipv6(
    ipv6: &Ipv6Addr,
    allow_private: bool,
    allow_loopback: bool,
    allow_link_local: bool,
) -> bool {
    // ACTOR_REM_2 R3: canonicalize IPv4-mapped IPv6 (::ffff:a.b.c.d) so a
    // v4 loopback/link-local/private address smuggled inside an IPv6 literal
    // cannot bypass the v4 bogon gates.
    if let Some(mapped) = ipv6.to_ipv4_mapped() {
        return is_safe_ipv4(&mapped, allow_private, allow_loopback, allow_link_local);
    }

    // Loopback (::1) must be checked before the deprecated IPv4-compatible
    // ::/96 range so allow_loopback continues to govern ::1.
    if ipv6.is_loopback() {
        return allow_loopback;
    }

    if ipv6.is_unspecified() {
        return false;
    }

    let segments = ipv6.segments();

    // Deprecated IPv4-compatible IPv6 (::/96, RFC 4291). :: and ::1 are handled above.
    if segments[0..6] == [0, 0, 0, 0, 0, 0] {
        return false;
    }

    // SIIT IPv4-translated IPv6 (::ffff:0:0:0/96, RFC 2765).
    if segments[0..4] == [0, 0, 0, 0] && segments[4] == 0xffff && segments[5] == 0 {
        return false;
    }

    // NAT64 well-known prefix (64:ff9b::/96, RFC 6052): check embedded IPv4.
    if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2..6] == [0, 0, 0, 0] {
        let embedded = Ipv4Addr::new(
            (segments[6] >> 8) as u8,
            segments[6] as u8,
            (segments[7] >> 8) as u8,
            segments[7] as u8,
        );
        return is_safe_ipv4(&embedded, allow_private, allow_loopback, allow_link_local);
    }

    // NAT64 local-use prefix (64:ff9b:1::/48, RFC 8215): reserved non-global
    // translation prefix with variable embedded IPv4 placement, never dialable.
    if segments[0] == 0x0064 && segments[1] == 0xff9b && segments[2] == 0x0001 {
        return false;
    }

    // 6to4 prefix (2002::/16, RFC 3056): check embedded IPv4 in segments 1..=2.
    if segments[0] == 0x2002 {
        let embedded = Ipv4Addr::new(
            (segments[1] >> 8) as u8,
            segments[1] as u8,
            (segments[2] >> 8) as u8,
            segments[2] as u8,
        );
        return is_safe_ipv4(&embedded, allow_private, allow_loopback, allow_link_local);
    }

    // Discard-only prefix (100::/64, RFC 6666).
    if segments[0] == 0x0100 && segments[1..4] == [0, 0, 0] {
        return false;
    }

    // Multicast (ff00::/8) is never a valid unicast peer target.
    if ipv6.is_multicast() {
        return false;
    }

    // Deprecated site-local unicast (fec0::/10, RFC 3879).
    if (segments[0] & 0xffc0) == 0xfec0 {
        return false;
    }

    // Teredo tunneling (2001::/32, RFC 4380).
    if segments[0] == 0x2001 && segments[1] == 0x0000 {
        return false;
    }

    // Benchmarking (2001:2::/48, RFC 5180).
    if segments[0] == 0x2001 && segments[1] == 0x0002 && segments[2] == 0x0000 {
        return false;
    }

    // ORCHIDv1 (2001:10::/28, RFC 4843) and ORCHIDv2 (2001:20::/28, RFC 7343).
    if segments[0] == 0x2001 && matches!(segments[1] & 0xfff0, 0x0010 | 0x0020) {
        return false;
    }

    if ipv6.is_unicast_link_local() && !allow_link_local {
        return false;
    }

    // Unique local addresses (fc00::/7)
    if ipv6.is_unique_local() && !allow_private {
        return false;
    }

    // Documentation prefix (2001:db8::/32, RFC3849) — mirror the v4 gate.
    if (segments[0] == 0x2001) && (segments[1] == 0x0db8) {
        return false;
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(ip: IpAddr) -> SocketAddr {
        SocketAddr::new(ip, 443)
    }

    #[test]
    fn multicast_is_never_safe_to_dial() {
        let multicast = [
            addr(IpAddr::V4(Ipv4Addr::new(224, 0, 0, 1))),
            addr(IpAddr::V6("ff02::1".parse().expect("IPv6 multicast"))),
        ];

        for candidate in multicast {
            for allow_private in [false, true] {
                for allow_loopback in [false, true] {
                    for allow_link_local in [false, true] {
                        assert!(
                            !is_safe_to_dial(
                                &candidate,
                                allow_private,
                                allow_loopback,
                                allow_link_local,
                            ),
                            "multicast address {candidate} must remain non-dialable"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn conditional_ranges_follow_only_their_matching_flag() {
        #[derive(Clone, Copy)]
        enum Gate {
            Private,
            Loopback,
            LinkLocal,
        }

        let cases = [
            (addr(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))), Gate::Private),
            (addr(IpAddr::V4(Ipv4Addr::LOCALHOST)), Gate::Loopback),
            (
                addr(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 1))),
                Gate::LinkLocal,
            ),
            (addr(IpAddr::V6(Ipv6Addr::LOCALHOST)), Gate::Loopback),
            (
                addr(IpAddr::V6("fc00::1".parse().expect("IPv6 ULA"))),
                Gate::Private,
            ),
            (
                addr(IpAddr::V6("fe80::1".parse().expect("IPv6 link-local"))),
                Gate::LinkLocal,
            ),
            (
                addr(IpAddr::V6(
                    "::ffff:10.0.0.1".parse().expect("mapped private IPv4"),
                )),
                Gate::Private,
            ),
        ];

        for (candidate, gate) in cases {
            for allow_private in [false, true] {
                for allow_loopback in [false, true] {
                    for allow_link_local in [false, true] {
                        let expected = match gate {
                            Gate::Private => allow_private,
                            Gate::Loopback => allow_loopback,
                            Gate::LinkLocal => allow_link_local,
                        };
                        assert_eq!(
                            is_safe_to_dial(
                                &candidate,
                                allow_private,
                                allow_loopback,
                                allow_link_local,
                            ),
                            expected,
                            "unexpected policy for {candidate} with private={allow_private}, loopback={allow_loopback}, link_local={allow_link_local}",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn unconditional_bogons_remain_blocked_when_all_flags_are_enabled() {
        let bogons = [
            addr(IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
            addr(IpAddr::V4(Ipv4Addr::BROADCAST)),
            addr(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1))),
            addr(IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
            addr(IpAddr::V6(
                "2001:db8::1".parse().expect("IPv6 documentation address"),
            )),
        ];

        for candidate in bogons {
            assert!(
                !is_safe_to_dial(&candidate, true, true, true),
                "unconditional bogon {candidate} must remain non-dialable"
            );
        }
    }

    #[test]
    fn public_unicast_is_safe_with_restrictive_flags() {
        let public = [
            addr(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))),
            addr(IpAddr::V6(
                "2606:4700:4700::1111".parse().expect("public IPv6 address"),
            )),
        ];

        for candidate in public {
            assert!(is_safe_to_dial(&candidate, false, false, false));
        }
    }

    #[test]
    fn extended_bogon_and_tunnel_ranges_are_enforced() {
        // Always rejected even when all allow_* flags are true.
        let unconditional_bogons = [
            addr(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 1))),
            addr(IpAddr::V4(Ipv4Addr::new(0, 255, 255, 255))),
            addr(IpAddr::V4(Ipv4Addr::new(198, 18, 0, 1))),
            addr(IpAddr::V4(Ipv4Addr::new(198, 19, 255, 254))),
            addr(IpAddr::V4(Ipv4Addr::new(240, 0, 0, 1))),
            addr(IpAddr::V4(Ipv4Addr::new(254, 1, 2, 3))),
            addr(IpAddr::V6("64:ff9b::0.0.0.1".parse().unwrap())),
            addr(IpAddr::V6("64:ff9b::240.0.0.1".parse().unwrap())),
            addr(IpAddr::V6("64:ff9b:1::1".parse().unwrap())), // RFC 8215 local-use NAT64
            addr(IpAddr::V6("64:ff9b:1:ffff::1".parse().unwrap())),
            addr(IpAddr::V6("2002:0000:0001::1".parse().unwrap())), // 6to4 0.0.0.1
            addr(IpAddr::V6("2002:f000:0001::1".parse().unwrap())), // 6to4 240.0.0.1
            addr(IpAddr::V6("100::1".parse().unwrap())),            // RFC 6666 discard
        ];
        for candidate in unconditional_bogons {
            assert!(
                !is_safe_to_dial(&candidate, true, true, true),
                "extended unconditional bogon {candidate} must remain blocked"
            );
        }

        // CGNAT 100.64.0.0/10 is rejected when !allow_private, allowed when allow_private.
        for cgnat in [
            addr(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 1))),
            addr(IpAddr::V4(Ipv4Addr::new(100, 127, 255, 254))),
        ] {
            assert!(!is_safe_to_dial(&cgnat, false, true, true));
            assert!(is_safe_to_dial(&cgnat, true, false, false));
        }
        // Adjacent public addresses outside 100.64.0.0/10 and 198.18.0.0/15 remain dialable.
        for public in [
            addr(IpAddr::V4(Ipv4Addr::new(100, 63, 255, 254))),
            addr(IpAddr::V4(Ipv4Addr::new(100, 128, 0, 1))),
            addr(IpAddr::V4(Ipv4Addr::new(198, 17, 255, 254))),
            addr(IpAddr::V4(Ipv4Addr::new(198, 20, 0, 1))),
            addr(IpAddr::V6("64:ff9b::8.8.8.8".parse().unwrap())),
            addr(IpAddr::V6("2002:0808:0808::1".parse().unwrap())),
        ] {
            assert!(
                is_safe_to_dial(&public, false, false, false),
                "public address {public} must remain dialable"
            );
        }

        // NAT64 and 6to4 must enforce embedded IPv4 private/loopback/link-local gates.
        let nat64_loopback = addr(IpAddr::V6("64:ff9b::127.0.0.1".parse().unwrap()));
        assert!(!is_safe_to_dial(&nat64_loopback, true, false, true));
        assert!(is_safe_to_dial(&nat64_loopback, false, true, false));

        let nat64_private = addr(IpAddr::V6("64:ff9b::10.0.0.1".parse().unwrap()));
        assert!(!is_safe_to_dial(&nat64_private, false, true, true));
        assert!(is_safe_to_dial(&nat64_private, true, false, false));

        let six_to_four_loopback = addr(IpAddr::V6("2002:7f00:0001::1".parse().unwrap()));
        assert!(!is_safe_to_dial(&six_to_four_loopback, true, false, true));
        assert!(is_safe_to_dial(&six_to_four_loopback, false, true, false));

        let six_to_four_private = addr(IpAddr::V6("2002:0a00:0001::1".parse().unwrap()));
        assert!(!is_safe_to_dial(&six_to_four_private, false, true, true));
        assert!(is_safe_to_dial(&six_to_four_private, true, false, false));

        let six_to_four_link_local = addr(IpAddr::V6("2002:a9fe:0101::1".parse().unwrap()));
        assert!(!is_safe_to_dial(&six_to_four_link_local, true, true, false));
        assert!(is_safe_to_dial(&six_to_four_link_local, false, false, true));

        // Port 0 and additional reserved/deprecated IPv4/IPv6 ranges are always rejected.
        assert!(!is_safe_to_dial(
            &SocketAddr::new(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)), 0),
            true,
            true,
            true,
        ));
        for extra_bogon in [
            addr(IpAddr::V4(Ipv4Addr::new(192, 0, 0, 1))),
            addr(IpAddr::V6("::8.8.8.8".parse().unwrap())),
            addr(IpAddr::V6("::127.0.0.1".parse().unwrap())),
            addr(IpAddr::V6("::ffff:0:8.8.8.8".parse().unwrap())),
            addr(IpAddr::V6("fec0::1".parse().unwrap())),
            addr(IpAddr::V6("2001:0000:4136:e378::1".parse().unwrap())),
            addr(IpAddr::V6("2001:2::1".parse().unwrap())),
            addr(IpAddr::V6("2001:10::1".parse().unwrap())),
            addr(IpAddr::V6("2001:20::1".parse().unwrap())),
        ] {
            assert!(
                !is_safe_to_dial(&extra_bogon, true, true, true),
                "additional bogon {extra_bogon} must remain blocked"
            );
        }
        // ::1 still respects allow_loopback.
        let v6_loopback = addr(IpAddr::V6(Ipv6Addr::LOCALHOST));
        assert!(!is_safe_to_dial(&v6_loopback, true, false, true));
        assert!(is_safe_to_dial(&v6_loopback, false, true, false));
    }
}
