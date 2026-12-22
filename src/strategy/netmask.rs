//! IPv4 addresses and blocks, as the netmask npm package 2.0.2 reads them (rollout-strategies.yaml
//! `matchers.IP_ADDRESS`).

/// An IPv4 block.
#[derive(Clone, Copy)]
pub(crate) struct Block {
    net: u32,
    mask: u32,
}

impl Block {
    /// A block in CIDR (`10.0.0.0/8`) or dotted-mask (`172.16.0.0/255.240.0.0`) form, or a single address.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let mut parts = text.split('/');
        let address = parts.next().unwrap_or_default();
        let mask = match parts.next().unwrap_or_default() {
            "" => u32::MAX,
            dotted if dotted.contains('.') => {
                let mask = parse_address(dotted)?;
                // the ones must come first; netmask reads 0.0.0.0 as a /32's shift, so it is not a mask
                if mask == 0 || mask.leading_ones() + mask.trailing_zeros() != 32 {
                    return None;
                }
                mask
            }
            bits => {
                // parseInt: leading digits are enough
                let bits = bits.trim_start();
                let bits = bits.strip_prefix('+').unwrap_or(bits);
                let end = bits.find(|c: char| !c.is_ascii_digit()).unwrap_or(bits.len());
                match bits[..end].parse::<u32>().ok()? {
                    0 => 0,
                    bits @ 1..=32 => u32::MAX << (32 - bits),
                    _ => return None,
                }
            }
        };
        Some(Self { net: parse_address(address)? & mask, mask })
    }

    /// The first and last addresses of a supplied address or block.
    pub(crate) fn parse_range(text: &str) -> Option<(u32, u32)> {
        let block = Self::parse(text)?;
        Some((block.net, block.net | !block.mask))
    }

    pub(crate) fn contains(self, address: u32) -> bool {
        address & self.mask == self.net
    }
}

/// A dotted quad, or the short forms `a.b.c`, `a.b` and `a`, each part decimal, octal (`0..`) or hex (`0x..`).
fn parse_address(text: &str) -> Option<u32> {
    let parts: Vec<u32> = text.split('.').map(parse_part).collect::<Option<_>>()?;
    let (last, leading) = parts.split_last()?;
    if leading.len() > 3 || leading.iter().any(|part| *part > 0xff) {
        return None;
    }
    let last_bits = 32 - 8 * leading.len() as u32;
    if u64::from(*last) >= 1u64 << last_bits {
        return None;
    }
    let high = leading.iter().fold(0u64, |value, part| value << 8 | u64::from(*part));
    Some((high << last_bits) as u32 | last)
}

fn parse_part(text: &str) -> Option<u32> {
    if !text.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None; // from_str_radix takes a sign
    }
    if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        return u32::from_str_radix(hex, 16).ok();
    }
    match text.strip_prefix('0') {
        Some(octal) if !octal.is_empty() => u32::from_str_radix(octal, 8).ok(),
        _ => text.parse().ok(),
    }
}
