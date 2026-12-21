use crate::{GossipNodeId, PublicKey};
use data_encoding::BASE32_DNSSEC;

const DOMAIN_SUFFIX: &str = ".icanact.invalid";
const ENCODED_NODE_ID_LEN: usize = 52;

/// Encode a GossipNodeId as a DNS-safe name.
pub fn encode(node_id: &GossipNodeId) -> String {
    let encoded = BASE32_DNSSEC.encode(node_id.as_bytes());
    format!("{}{}", encoded.to_lowercase(), DOMAIN_SUFFIX)
}

/// Decode a DNS name back to GossipNodeId.
///
/// Accepts only the canonical `<52-char-base32>.icanact.invalid` form or a bare
/// 52-character dotless label; foreign domains and extra/trailing dots are
/// rejected so attacker-controlled hostnames cannot spoof pinned node identities.
pub fn decode(name: &str) -> Option<GossipNodeId> {
    let node_part = if let Some(stripped) = name.strip_suffix(DOMAIN_SUFFIX) {
        stripped
    } else if !name.contains('.') && name.len() == ENCODED_NODE_ID_LEN {
        name
    } else {
        return None;
    };

    if node_part.len() != ENCODED_NODE_ID_LEN || node_part.contains('.') {
        return None;
    }

    let bytes = BASE32_DNSSEC
        .decode(node_part.to_uppercase().as_bytes())
        .ok()?;

    PublicKey::from_bytes(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SecretKey;

    #[test]
    fn decode_rejects_foreign_domains_and_extra_dots() {
        let node_id = SecretKey::generate().public();
        let encoded = encode(&node_id);
        let label = encoded
            .strip_suffix(".icanact.invalid")
            .expect("encoded name must end with .icanact.invalid");
        assert_eq!(label.len(), 52);

        // Valid forms: canonical `.icanact.invalid` and exact 52-char dotless label.
        assert_eq!(decode(&encoded), Some(node_id));
        assert_eq!(decode(label), Some(node_id));

        // Arbitrary foreign domains MUST be rejected.
        assert_eq!(decode(&format!("{label}.attacker.com")), None);
        assert_eq!(decode(&format!("{label}.example.org")), None);

        // Trailing or interior dots inside the label or suffix MUST be rejected.
        assert_eq!(decode(&format!("{label}..icanact.invalid")), None);
        assert_eq!(decode(&format!("sub.{label}.icanact.invalid")), None);
        assert_eq!(decode(&format!("{label}.icanact.invalid.")), None);
        assert_eq!(decode(&format!("{label}.")), None);
    }
}
