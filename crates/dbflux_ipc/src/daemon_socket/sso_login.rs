//! What the two ends of an AWS SSO login on a daemon share: how one ends, and
//! which verification URL may be shown to a person and opened in a browser.

use serde::{Deserialize, Serialize};

/// How a login the daemon ran ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum SsoLoginOutcome {
    /// The daemon's user holds the session's token.
    SignedIn,
    /// The person at the browser refused the request.
    Denied,
    /// The code ran out before anyone approved it.
    Expired,
    /// It was cancelled, nobody waited for it any more, or the daemon stopped.
    Cancelled,
    /// `reason` is the daemon's own text, never the CLI's output.
    Failed { reason: String },
    /// An outcome this build does not know. It is never sent.
    #[serde(other)]
    Unknown,
}

/// The hosts a sign-in page may be on. `*` is one label, `**` one or more, and
/// `{region}` a label shaped like a region.
///
/// The access portals are those the AWS CLI takes for AWS's own
/// (`awscli/customizations/sso/resolve.py`: `_AWS_OWNED_SUFFIXES`,
/// `_AWS_OWNED_EXACT`, `_REGION_PATTERNS`); `device.sso` is where its device
/// flow sends a person.
const SIGN_IN_HOSTS: [&str; 15] = [
    "device.sso.{region}.amazonaws.com",
    "device.sso.{region}.amazonaws.com.cn",
    "device.sso.{region}.amazonaws.eu",
    "identitycenter.amazonaws.com",
    "identitycenter.amazonaws.com.cn",
    "identitycenter.amazonaws.eu",
    "identitycenter.us-gov.amazonaws.com",
    "**.awsapps.com",
    "**.awsapps.cn",
    "*.portal.{region}.app.aws",
    "*.{region}.portal.amazonaws.com",
    "*.{region}.portal.amazonaws.com.cn",
    "*.{region}.portal.amazonaws.eu",
    "*.portal.{region}.app.amazonwebservices.com.cn",
    "*.portal.{region}.api.amazonwebservices.eu",
];

/// Whether `url` is a sign-in page of AWS, safe to show and to open.
///
/// It must be `https`, carry no user info, port, space or backslash, and name
/// one of the hosts in this module's table, in the commercial, China, GovCloud
/// or European sovereign partitions. Other hosts under `amazonaws.com` are
/// refused: anyone can create one.
pub fn is_aws_verification_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://") else {
        return false;
    };
    if !url
        .chars()
        .all(|character| character.is_ascii_graphic() && character != '\\')
    {
        return false;
    }
    let host = rest
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let labels: Vec<&str> = host.split('.').collect();
    let well_formed = labels.iter().all(|label| {
        !label.is_empty()
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    });
    well_formed
        && SIGN_IN_HOSTS
            .iter()
            .any(|pattern| host_matches(pattern, &labels))
}

fn host_matches(pattern: &str, labels: &[&str]) -> bool {
    let mut remaining = labels.iter().rev();
    for expected in pattern.rsplit('.') {
        let Some(label) = remaining.next() else {
            return false;
        };
        let fits = match expected {
            "**" => return true,
            "*" => true,
            "{region}" => is_region(label),
            literal => *label == literal,
        };
        if !fits {
            return false;
        }
    }
    remaining.next().is_none()
}

/// `us-east-1`, `us-gov-west-1`, `eusc-de-east-1`: words, then a number.
fn is_region(label: &str) -> bool {
    let parts: Vec<&str> = label.split('-').collect();
    let Some((number, words)) = parts.split_last() else {
        return false;
    };
    words.len() >= 2
        && words
            .iter()
            .all(|word| !word.is_empty() && word.bytes().all(|byte| byte.is_ascii_alphabetic()))
        && !number.is_empty()
        && number.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::is_aws_verification_url;

    #[test]
    fn the_sign_in_pages_of_every_partition_are_accepted() {
        for url in [
            "https://device.sso.us-east-1.amazonaws.com/?user_code=ABCD-EFGH",
            "https://device.sso.us-gov-west-1.amazonaws.com/?user_code=ABCD-EFGH",
            "https://device.sso.cn-north-1.amazonaws.com.cn/?user_code=ABCD-EFGH",
            "https://my-org.awsapps.com/start/#/device?user_code=ABCD-EFGH",
            "https://start.us-gov-home.awsapps.com/directory/x#/device?user_code=ABCD-EFGH",
            "https://start.home.awsapps.cn/directory/x#/device?user_code=ABCD-EFGH",
            "https://ssoins-1234.portal.eu-west-1.app.aws/#/device?user_code=ABCD-EFGH",
            "https://device.sso.eusc-de-east-1.amazonaws.eu/",
            "https://identitycenter.amazonaws.com/ssoins-1/#/device?user_code=ABCD-EFGH",
            "https://identitycenter.amazonaws.com.cn/ssoins-1/",
            "https://identitycenter.us-gov.amazonaws.com/ssoins-1/",
            "https://identitycenter.amazonaws.eu/ssoins-1/",
            "https://ssoins-1.us-east-1.portal.amazonaws.com/",
            "https://ssoins-1.cn-north-1.portal.amazonaws.com.cn/",
            "https://ssoins-1.eusc-de-east-1.portal.amazonaws.eu/",
            "https://ssoins-1.portal.cn-north-1.app.amazonwebservices.com.cn/",
            "https://ssoins-1.portal.eusc-de-east-1.api.amazonwebservices.eu/",
            "https://D-1234567890.AWSAPPS.COM/start/",
        ] {
            assert!(is_aws_verification_url(url), "{url}");
        }
    }

    #[test]
    fn everything_else_is_refused() {
        for url in [
            "http://device.sso.us-east-1.amazonaws.com/",
            "HTTPS://device.sso.us-east-1.amazonaws.com/",
            "https://evil.example/?user_code=ABCD-EFGH",
            "https://bucket.s3.amazonaws.com/device",
            "https://device.sso.us-east-1.amazonaws.com.evil.example/",
            "https://awsapps.com/",
            "https://my-org.awsapps.com.evil.example/",
            "https://evilawsapps.com/",
            "https://my-org.awsapps.com@evil.example/",
            "https://evil.example\\@my-org.awsapps.com/",
            "https://my-org.awsapps.com:8443/",
            "https://.awsapps.com/",
            "https://x.lambda-url.us-east-1.on.aws/",
            "https://device.sso.s3.amazonaws.com/",
            "https://device.sso.s3-us-west-2.amazonaws.com/",
            "https://ssoins-1.s3.portal.amazonaws.com/",
            "https://ssoins-1.portal.x.app.aws/",
            "https://portal.us-east-1.app.aws/",
            "https://a.b.portal.us-east-1.app.aws/",
            "https://identitycenter.example.amazonaws.com/",
            "https://x.identitycenter.amazonaws.com/",
            "https://my-org.awsapps.com/a b",
            "https:///start",
            "",
        ] {
            assert!(!is_aws_verification_url(url), "{url}");
        }
    }
}
