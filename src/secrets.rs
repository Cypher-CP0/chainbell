use anyhow::{Context, Result, anyhow};
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::rand::{SecureRandom, SystemRandom};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct Secrets(Arc<LessSafeKey>);

impl Secrets {
    pub(crate) fn from_env() -> Result<Self> {
        let key = std::env::var("CHAINBELL_ENCRYPTION_KEY").context("set CHAINBELL_ENCRYPTION_KEY to a random 32-byte key encoded as 64 hex characters")?;
        let bytes = hex::decode(key.trim()).map_err(|_| anyhow!("CHAINBELL_ENCRYPTION_KEY must be hex"))?;
        Self::new(&bytes)
    }

    pub(crate) fn new(bytes: &[u8]) -> Result<Self> {
        let key = UnboundKey::new(&AES_256_GCM, bytes).map_err(|_| anyhow!("CHAINBELL_ENCRYPTION_KEY must contain exactly 32 bytes"))?;
        Ok(Self(Arc::new(LessSafeKey::new(key))))
    }

    pub(crate) fn random() -> Result<Self> {
        let mut key = [0; 32];
        SystemRandom::new().fill(&mut key).map_err(|_| anyhow!("could not generate encryption key"))?;
        Self::new(&key)
    }

    pub(crate) fn seal(&self, id: &str, value: &str) -> Result<Vec<u8>> {
        let mut nonce = [0; ring::aead::NONCE_LEN];
        SystemRandom::new().fill(&mut nonce).map_err(|_| anyhow!("could not generate secret nonce"))?;
        let mut ciphertext = value.as_bytes().to_vec();
        self.0
            .seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(id.as_bytes()), &mut ciphertext)
            .map_err(|_| anyhow!("could not encrypt webhook secret"))?;
        let mut stored = nonce.to_vec();
        stored.extend(ciphertext);
        Ok(stored)
    }

    pub(crate) fn open(&self, id: &str, mut stored: Vec<u8>) -> Result<String> {
        let (nonce, ciphertext) = stored.split_at_mut_checked(ring::aead::NONCE_LEN).context("invalid encrypted secret")?;
        let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| anyhow!("invalid secret nonce"))?;
        let secret = self
            .0
            .open_in_place(nonce, Aad::from(id.as_bytes()), ciphertext)
            .map_err(|_| anyhow!("could not decrypt webhook secret with the configured encryption key"))?;
        Ok(std::str::from_utf8(secret)?.to_string())
    }
}
