use std::path::Path;

use dbflux_core::ReleaseChannel;

use super::channel;

#[test]
fn the_channel_of_the_keys_follows_the_database() {
    let of = |channel_of_build: ReleaseChannel| {
        channel(&Path::new("/data/dbflux").join(channel_of_build.db_file_name()))
    };

    assert_eq!(of(ReleaseChannel::Stable), "stable");
    assert_eq!(of(ReleaseChannel::Rc), "stable");
    assert_eq!(of(ReleaseChannel::Nightly), "nightly");
}
