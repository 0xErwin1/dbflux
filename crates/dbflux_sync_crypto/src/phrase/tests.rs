use sha2::{Digest, Sha256};

use super::{ENGLISH, RecoveryPhrase};
use crate::{error::Error, random::tests::Script};

/// The 256-bit English vectors of BIP-39 by Trezor.
const VECTORS: [(&str, &str); 8] = [
    (
        "0000000000000000000000000000000000000000000000000000000000000000",
        "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art",
    ),
    (
        "7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f7f",
        "legal winner thank year wave sausage worth useful legal winner thank year wave sausage worth useful legal winner thank year wave sausage worth title",
    ),
    (
        "8080808080808080808080808080808080808080808080808080808080808080",
        "letter advice cage absurd amount doctor acoustic avoid letter advice cage absurd amount doctor acoustic avoid letter advice cage absurd amount doctor acoustic bless",
    ),
    (
        "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
        "zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo zoo vote",
    ),
    (
        "68a79eaca2324873eacc50cb9c6eca8cc68ea5d936f98787c60c7ebc74e6ce7c",
        "hamster diagram private dutch cause delay private meat slide toddler razor book happy fancy gospel tennis maple dilemma loan word shrug inflict delay length",
    ),
    (
        "9f6a2878b2520799a44ef18bc7df394e7061a224d2c33cd015b157d746869863",
        "panda eyebrow bullet gorilla call smoke muffin taste mesh discover soft ostrich alcohol speed nation flash devote level hobby quick inner drive ghost inside",
    ),
    (
        "066dca1a2bb7e8a1db2832148ce9933eea0f3ac9548d793112d9a95c9407efad",
        "all hour make first leader extend hole alien behind guard gospel lava path output census museum junior mass reopen famous sing advance salt reform",
    ),
    (
        "f585c11aec520db57dd353c69554b21a89b20fb0650966fa0a9d6f74fd989d8f",
        "void come effort suffer camp survey warrior heavy shoot primary clutch crush open amazing screen patrol group space point ten exist slush involve unfold",
    ),
];

const PHRASE: &str = VECTORS[4].1;

fn words() -> Vec<&'static str> {
    PHRASE.split(' ').collect()
}

fn entropy_of(text: &str) -> Result<String, Error> {
    RecoveryPhrase::parse(text).map(|phrase| hex::encode(phrase.entropy.expose()))
}

#[test]
fn the_list_is_the_one_of_bip_39() {
    assert_eq!(
        hex::encode(Sha256::digest(ENGLISH.as_bytes())),
        "2f5eed53a4727b4bf8880d8f3f199efc90e58503646d9ff8eff3a2ed3b24dbda"
    );
}

#[test]
fn trezor_vectors_are_written_and_read() {
    for (entropy, phrase) in VECTORS {
        let drawn = hex::decode(entropy).unwrap();
        let generated = RecoveryPhrase::generate_with(&mut Script::new(drawn)).unwrap();

        assert_eq!(generated.words().as_str(), phrase);
        assert_eq!(entropy_of(phrase).as_deref(), Ok(entropy));
    }
}

// The vector of the README, computed independently with Python.
#[test]
fn the_phrase_of_the_readme_vector() {
    let drawn: Vec<u8> = (0..32).collect();
    let phrase = RecoveryPhrase::generate_with(&mut Script::new(drawn)).unwrap();

    assert_eq!(
        phrase.words().as_str(),
        "abandon amount liar amount expire adjust cage candy arch gather drum bullet absurd math era live bid rhythm alien crouch range attend journey unaware"
    );
}

#[test]
fn generated_phrases_differ_and_are_read_back() {
    let first = RecoveryPhrase::generate().unwrap();
    let second = RecoveryPhrase::generate().unwrap();

    assert_ne!(*first.words(), *second.words());
    assert_eq!(
        entropy_of(&first.words()),
        Ok(hex::encode(first.entropy.expose()))
    );
}

#[test]
fn a_failure_of_the_randomness_is_an_error() {
    let result = RecoveryPhrase::generate_with(&mut Script::new(vec![1; 31]));

    assert_eq!(result.err(), Some(Error::Randomness));
}

#[test]
fn any_ascii_white_space_and_case_are_accepted() {
    let text = format!(
        " \t\r\n{}\n",
        PHRASE.to_ascii_uppercase().replace(' ', " \t\x0c\r\n ")
    );

    assert_eq!(entropy_of(&text).as_deref(), Ok(VECTORS[4].0));
}

#[test]
fn other_separators_are_not_white_space() {
    for separator in ["\u{a0}", "\u{3000}", ",", "-"] {
        let text = PHRASE.replacen(' ', separator, 1);

        assert_eq!(
            entropy_of(&text),
            Err(Error::PhraseWordCount { count: 23 }),
            "{separator:?}"
        );
    }
}

#[test]
fn it_needs_24_words() {
    let words = words();

    for (text, count) in [
        (String::new(), 0),
        (words[..23].join(" "), 23),
        (format!("{PHRASE} zoo"), 25),
        (words[..12].join(" "), 12),
    ] {
        assert_eq!(entropy_of(&text), Err(Error::PhraseWordCount { count }));
    }
}

#[test]
fn it_says_which_positions_are_not_in_the_list() {
    let mut changed = words();
    changed[0] = "hamste";
    changed[7] = "meatt";
    changed[11] = "abcdefghij";
    changed[23] = "l\u{e9}ngth";

    assert_eq!(
        entropy_of(&changed.join(" ")),
        Err(Error::PhraseUnknownWords {
            positions: vec![1, 8, 12, 24]
        })
    );
}

#[test]
fn a_word_followed_by_a_nul_is_not_in_the_list() {
    let text = PHRASE.replacen("hamster", "hamster\0", 1);

    assert_eq!(
        entropy_of(&text),
        Err(Error::PhraseUnknownWords { positions: vec![1] })
    );
}

#[test]
fn the_checksum_is_checked() {
    let mut swapped = words();
    swapped.swap(0, 1);

    let mut last = words();
    last[23] = "zoo";

    for changed in [swapped, last] {
        assert_eq!(entropy_of(&changed.join(" ")), Err(Error::PhraseChecksum));
    }
}

#[test]
fn no_error_and_no_debug_carries_a_word() {
    let mut changed = words();
    changed[3] = "zzqqzz";
    let error = RecoveryPhrase::parse(&changed.join(" ")).err().unwrap();
    let phrase = RecoveryPhrase::parse(PHRASE).unwrap();
    let shown = format!("{error} {error:?}");

    assert!(!shown.contains("zzqqzz"), "{shown}");
    assert_eq!(format!("{phrase:?}"), "RecoveryPhrase(redacted)");
}

#[test]
fn a_word_with_more_letters_after_it_is_not_in_the_list() {
    let mut changed = words();
    // The first eight letters are a word of the list.
    changed[0] = "abstractx";

    assert_eq!(
        entropy_of(&changed.join(" ")),
        Err(Error::PhraseUnknownWords { positions: vec![1] })
    );
}
