use dbflux_sync_protocol::Nonce;

use super::{fresh_nonce, open, seal};
use crate::{error::Error, random::tests::Script, wiped::Wiped};

/// draft-irtf-cfrg-xchacha, appendix A.3.1.
const PLAINTEXT: &[u8] = b"Ladies and Gentlemen of the class of '99: If I could offer you only one tip for the future, sunscreen would be it.";
const CIPHERTEXT: &str = "bd6d179d3e83d43b9576579493c0e939572a1700252bfaccbed2902c21396cbb731c7f1b0b4aa6440bf3a82f4eda7e39ae64c6708c54c216cb96b72e1213b4522f8c9ba40db5d945b11b69b982c1bb9e3f3fac2bc369488f76b2383565d3fff921f9664c97637da9768812f615c68b13b52e";
const TAG: &str = "c0875924c1c7987947deafd8780acf49";

fn key() -> Wiped<32> {
    let mut key = Wiped::zeroed();
    *key.expose_mut() = std::array::from_fn(|index| 0x80 + index as u8);
    key
}

fn nonce() -> Nonce {
    Nonce::new(std::array::from_fn(|index| 0x40 + index as u8))
}

fn associated_data() -> Vec<u8> {
    hex::decode("50515253c0c1c2c3c4c5c6c7").unwrap()
}

#[test]
fn matches_the_xchacha20_poly1305_draft_vector() {
    let mut buffer = PLAINTEXT.to_vec();
    seal(&key(), &nonce(), &associated_data(), &mut buffer).unwrap();

    assert_eq!(hex::encode(&buffer), format!("{CIPHERTEXT}{TAG}"));

    let opened = open(&key(), &nonce(), &associated_data(), &buffer).unwrap();
    assert_eq!(opened.as_slice(), PLAINTEXT);
}

#[test]
fn a_change_of_any_input_is_one_error() {
    let mut sealed = PLAINTEXT.to_vec();
    seal(&key(), &nonce(), &associated_data(), &mut sealed).unwrap();

    for position in [0, sealed.len() - 16, sealed.len() - 1] {
        let mut changed = sealed.clone();
        changed[position] ^= 1;
        let result = open(&key(), &nonce(), &associated_data(), &changed);

        assert_eq!(result.err(), Some(Error::Decryption), "{position}");
    }

    for length in [0, 15, sealed.len() - 1] {
        let result = open(&key(), &nonce(), &associated_data(), &sealed[..length]);

        assert_eq!(result.err(), Some(Error::Decryption), "{length}");
    }

    let other_data = open(&key(), &nonce(), b"", &sealed);
    assert_eq!(other_data.err(), Some(Error::Decryption));
}

#[test]
fn a_nonce_is_24_drawn_bytes() {
    let mut script = Script::new((0..24).collect::<Vec<u8>>());
    let nonce = fresh_nonce(&mut script).unwrap();

    assert_eq!(nonce.as_bytes().to_vec(), (0..24).collect::<Vec<u8>>());
    assert_eq!(
        fresh_nonce(&mut Script::new(vec![0; 23])).err(),
        Some(Error::Randomness)
    );
}
