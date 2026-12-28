use super::AuthWait;

#[tokio::test]
async fn a_check_that_nothing_ends_answers() {
    let wait = AuthWait::default();

    assert_eq!(wait.run(async { 1 }).await, Some(1));
}

#[tokio::test]
async fn closing_wins_over_a_check_that_succeeds_at_the_same_moment() {
    let wait = AuthWait::default();

    let outcome = wait
        .run(async {
            wait.close();
            1
        })
        .await;

    assert_eq!(outcome, None);
}

#[tokio::test]
async fn a_cancel_wins_over_a_check_that_succeeds_at_the_same_moment() {
    let wait = AuthWait::default();

    let outcome = wait
        .run(async {
            assert!(wait.cancel());
            1
        })
        .await;

    assert_eq!(outcome, None);
}
