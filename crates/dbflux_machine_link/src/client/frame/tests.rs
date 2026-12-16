use super::*;

async fn frames(input: &[u8], cap: usize) -> Vec<Result<Option<Vec<u8>>, String>> {
    let mut reader = FrameReader::new(input, cap);
    let mut results = Vec::new();
    loop {
        let result = reader
            .next_frame()
            .await
            .map(|frame| frame.map(|bytes| bytes.to_vec()));
        let stop = !matches!(result, Ok(Some(_)));
        results.push(result.map_err(|error| format!("{error:?}")));
        if stop {
            return results;
        }
    }
}

#[tokio::test]
async fn frames_split_on_newlines_and_end_cleanly() {
    let results = frames(b"one\ntwo\n", 64).await;

    assert_eq!(
        results,
        vec![
            Ok(Some(b"one".to_vec())),
            Ok(Some(b"two".to_vec())),
            Ok(None)
        ]
    );
}

#[tokio::test]
async fn a_frame_without_its_newline_at_the_end_is_truncated() {
    let results = frames(b"one\npartial", 64).await;

    assert_eq!(results.first(), Some(&Ok(Some(b"one".to_vec()))));
    assert_eq!(results.get(1), Some(&Err("Truncated".to_string())));
}

#[tokio::test]
async fn a_frame_over_the_cap_is_refused_before_it_is_buffered() {
    let results = frames(&[b'a'; 100], 10).await;

    assert_eq!(results, vec![Err("TooLong".to_string())]);
}

#[tokio::test]
async fn a_frame_exactly_at_the_cap_is_accepted() {
    let mut input = vec![b'a'; 10];
    input.push(b'\n');

    let results = frames(&input, 10).await;

    assert_eq!(results.first(), Some(&Ok(Some(vec![b'a'; 10]))));
}
