//! Drop-in `librqbit-sha1-wrapper` backed by `ring` (SHA-1) and `sha2` (hardware-accelerated
//! SHA-256), avoiding a duplicate `aws-lc-rs` / `aws-lc-sys` crypto stack in `peartube-native`.

use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY};
use sha2::Digest;

pub trait ISha1 {
    fn new() -> Self;
    fn update(&mut self, buf: &[u8]);
    fn finish(self) -> [u8; 20];
}

pub trait ISha256 {
    fn new() -> Self;
    fn update(&mut self, buf: &[u8]);
    fn finish(self) -> [u8; 32];

    fn finish_id32(self) -> [u8; 32]
    where
        Self: Sized,
    {
        self.finish()
    }
}

pub struct Sha1 {
    ctx: Context,
}

impl ISha1 for Sha1 {
    fn new() -> Self {
        Self {
            ctx: Context::new(&SHA1_FOR_LEGACY_USE_ONLY),
        }
    }

    fn update(&mut self, buf: &[u8]) {
        self.ctx.update(buf);
    }

    fn finish(self) -> [u8; 20] {
        let digest = self.ctx.finish();
        let mut out = [0u8; 20];
        out.copy_from_slice(digest.as_ref());
        out
    }
}

pub struct Sha256 {
    hasher: sha2::Sha256,
}

impl ISha256 for Sha256 {
    fn new() -> Self {
        Self {
            hasher: sha2::Sha256::new(),
        }
    }

    fn update(&mut self, buf: &[u8]) {
        self.hasher.update(buf);
    }

    fn finish(self) -> [u8; 32] {
        self.hasher.finalize().into()
    }
}

#[cfg(test)]
mod tests {
    use super::{ISha1, ISha256, Sha1, Sha256};

    #[test]
    fn sha1_and_sha256_empty_vectors() {
        let h1 = Sha1::new().finish();
        assert_eq!(
            h1,
            [
                0xda, 0x39, 0xa3, 0xee, 0x5e, 0x6b, 0x4b, 0x0d, 0x32, 0x55, 0xbf, 0xef, 0x95, 0x60,
                0x18, 0x90, 0xaf, 0xd8, 0x07, 0x09,
            ]
        );
        let h256 = Sha256::new().finish();
        assert_eq!(
            h256,
            [
                0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f,
                0xb9, 0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b,
                0x78, 0x52, 0xb8, 0x55,
            ]
        );
    }
}
