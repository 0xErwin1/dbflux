use dbflux_core::sanitize_uri;

#[test]
fn redacts_a_password_that_contains_an_unencoded_delimiter() {
    let cases = [
        (
            "postgresql://app:hun/ter2@db:5432/x",
            "postgresql://app:***@db:5432/x",
        ),
        (
            "mysql://app:hun/ter2@db:3306/x",
            "mysql://app:***@db:3306/x",
        ),
        ("redis://:hun#ter2@db:6379/0", "redis://:***@db:6379/0"),
        ("mongodb://app:hun?ter2@db/x", "mongodb://app:***@db/x"),
        (
            "postgres://app:12/ter2@db:5432/x",
            "postgres://app:***@db:5432/x",
        ),
        ("mysql://app:hu@n/ter2@db/x", "mysql://app:***@db/x"),
        // Nothing here can be told apart from a password, so all of it goes.
        ("mysql://db:bad/app?password=hun@ter2", "mysql://db:***"),
        ("mysql://app:hu;pwd=n@db/x", "mysql://app:***"),
        // With a sensitive parameter before the first `:`, hiding its value also
        // hides where the password starts, so nothing after it is kept.
        (
            "mysql://app&password=x:hun&ter2@db/x",
            "mysql://app&password=***",
        ),
        (
            "mysql://app&password=x:hun&ter#a=2@db/x",
            "mysql://app&password=***",
        ),
        ("mysql://app;pwd=:hun;ter2@db/x", "mysql://app;pwd=***"),
        ("mysql://app:hun@ter&pwd=2@db/x", "mysql://app:***"),
        (
            "mysql://app:hun#ter2@db/x?password=extra",
            "mysql://app:***@db/x?password=***",
        ),
        (
            "postgresql://app:hun ter2@db/x",
            "postgresql://app:***@db/x",
        ),
        (
            "postgresql://app:hun\"ter2@db/x",
            "postgresql://app:***@db/x",
        ),
        ("postgresql://app:12?ter2@db/x", "postgresql://app:***@db/x"),
        (
            "postgresql://app@db/x?options=see http://me:hunter2@proxy/",
            "postgresql://app@db/x?options=see http://me:***@proxy/",
        ),
        ("postgresql://app:12#ter2@db/x", "postgresql://app:***@db/x"),
        (
            "postgresql://app:hu@n?ter2@db/x",
            "postgresql://app:***@db/x",
        ),
        (
            "postgresql://team/app:hunter2@db/x",
            "postgresql://team/app:***@db/x",
        ),
        (
            "postgresql://app@db/x?sslpassword=hunter2",
            "postgresql://app@db/x?sslpassword=***",
        ),
        (
            "mongodb://app@db/x?tlsCertificateKeyFilePassword=hunter2&w=1",
            "mongodb://app@db/x?tlsCertificateKeyFilePassword=***&w=1",
        ),
        (
            "mysql://app:hun/ter2@db/x?password=a@b",
            "mysql://app:***@db/x?password=***",
        ),
    ];

    for (input, expected) in cases {
        assert_eq!(sanitize_uri(input), expected, "input: {input}");
    }
}

#[test]
fn redacts_the_password_of_the_keyword_form() {
    let cases = [
        (
            "host=db port=5432 user=app password=hunter2 dbname=x",
            "host=db port=5432 user=app password=*** dbname=x",
        ),
        (
            "password = 'hun ter\\' 2' host=db",
            "password = *** host=db",
        ),
        ("host=db sslpassword=hunter2", "host=db sslpassword=***"),
        (
            "host=db password='' user=app",
            "host=db password='' user=app",
        ),
        ("host=db password=a://hunter2", "host=db password=***"),
    ];

    for (input, expected) in cases {
        assert_eq!(sanitize_uri(input), expected, "input: {input}");
    }
}

#[test]
fn keeps_well_formed_uris_readable() {
    for input in [
        "postgresql://app@db:5432/x",
        "mongodb://h1:27017,h2:27017/db?appName=me@corp",
        "postgresql://db:5432/x?user=me@corp",
        "postgresql://app@db/x?application_name=a@b",
        "postgresql://db/x?host=/var/run/postgresql",
        "http://db:8086/api/a@b",
        "https://example.com/a@b",
        "redis://[::1]:6379/0",
        "/tmp/app.db",
    ] {
        assert_eq!(sanitize_uri(input), input);
    }
}
