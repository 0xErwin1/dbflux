use super::{join_fields, split_fields, write_json};

#[test]
fn writes_lengths_fields_and_zero_padding() {
    let buffer = join_fields(&[b"ab", b"c"], 16).unwrap();

    assert_eq!(
        buffer.as_slice(),
        [0, 0, 0, 2, b'a', b'b', 0, 0, 0, 1, b'c', 0, 0, 0, 0, 0]
    );
}

#[test]
fn refuses_fields_that_exceed_the_padded_size() {
    assert!(join_fields(&[b"abcd"], 7).is_none());
    assert!(join_fields(&[b"abcd"], 8).is_some());
}

#[test]
fn reads_the_fields_and_their_length() {
    let buffer = join_fields(&[b"ab", b""], 32).unwrap();
    let (fields, used) = split_fields::<2>(&buffer).unwrap();

    assert_eq!(fields, [b"ab".as_slice(), b""]);
    assert_eq!(used, 10);
}

#[test]
fn every_padding_byte_must_be_zero() {
    let buffer = join_fields(&[b"ab"], 32).unwrap();

    for position in 6..32 {
        let mut changed = buffer.to_vec();
        changed[position] = 1;

        assert!(split_fields::<1>(&changed).is_none(), "{position}");
    }
}

#[test]
fn a_length_that_does_not_fit_is_refused() {
    for plaintext in [
        &[][..],
        &[0, 0, 0],
        &[0, 0, 0, 1],
        &[0, 0, 0, 5, 1, 2, 3, 4],
        &[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0],
    ] {
        assert!(split_fields::<1>(plaintext).is_none(), "{plaintext:?}");
    }

    assert!(split_fields::<2>(&[0, 0, 0, 1, 7, 0, 0, 0]).is_none());
}

#[test]
fn json_is_written_into_a_buffer_that_does_not_grow() {
    let mut buffer = [0; 5];

    assert_eq!(
        write_json(&"abc", &mut buffer),
        Some(br#""abc""#.as_slice())
    );
    assert_eq!(write_json(&"abcd", &mut buffer), None);
}
