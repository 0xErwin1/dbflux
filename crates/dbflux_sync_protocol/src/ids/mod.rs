//! Identifiers and collection names.

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use uuid::Uuid;

use crate::{
    error::Error,
    limits::{MAX_COLLECTION_NAME_BYTES, MAX_LOCAL_ID_BYTES},
};

macro_rules! uuid_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Uuid);

        impl $name {
            pub const fn new(uuid: Uuid) -> Self {
                Self(uuid)
            }

            pub const fn as_uuid(&self) -> &Uuid {
                &self.0
            }
        }

        impl From<Uuid> for $name {
            fn from(uuid: Uuid) -> Self {
                Self(uuid)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, concat!(stringify!($name), "({})"), self.0.hyphenated())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0.hyphenated(), formatter)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(&self.0.hyphenated())
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = String::deserialize(deserializer)?;
                parse_lowercase_hyphenated(&text).map(Self).map_err(D::Error::custom)
            }
        }
    };
}

uuid_id!(
    /// One person, with their devices and recovery key.
    AccountId
);
uuid_id!(
    /// One set of records with its own feed and keys.
    SpaceId
);
uuid_id!(
    /// One installation of a client on one machine and release channel.
    DeviceId
);
uuid_id!(
    /// One record in a space, as the server sees it (README "Record ids").
    RecordId
);
uuid_id!(
    /// One symmetric key.
    KeyId
);
uuid_id!(
    /// One enrollment attempt, derived from its code (README "Enrollment").
    RequestId
);

fn parse_lowercase_hyphenated(text: &str) -> Result<Uuid, Error> {
    let invalid = || Error::InvalidUuid {
        value: text.to_owned(),
    };
    let uuid = Uuid::try_parse(text).map_err(|_| invalid())?;

    if uuid.hyphenated().to_string() != text {
        return Err(invalid());
    }

    Ok(uuid)
}

/// A collection name matching `[a-z][a-z0-9_]{0,63}`.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CollectionName(String);

impl CollectionName {
    pub fn new(name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();
        let mut characters = name.bytes();
        let starts_well = characters
            .next()
            .is_some_and(|first| first.is_ascii_lowercase());
        let rest_is_valid =
            characters.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_');

        if !starts_well || !rest_is_valid || name.len() > MAX_COLLECTION_NAME_BYTES {
            return Err(Error::InvalidCollectionName { name });
        }

        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for CollectionName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self, Error> {
        Self::new(name)
    }
}

impl From<CollectionName> for String {
    fn from(name: CollectionName) -> String {
        name.0
    }
}

impl fmt::Debug for CollectionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "CollectionName({})", self.0)
    }
}

impl fmt::Display for CollectionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The id a client gives a record inside its collection, 1 to 128 bytes. Only
/// ever sent inside a sealed record.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct LocalId(String);

impl LocalId {
    pub fn new(id: impl Into<String>) -> Result<Self, Error> {
        let id = id.into();

        if id.is_empty() || id.len() > MAX_LOCAL_ID_BYTES {
            return Err(Error::InvalidLocalId {
                len: id.len(),
                limit: MAX_LOCAL_ID_BYTES,
            });
        }

        Ok(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for LocalId {
    type Error = Error;

    fn try_from(id: String) -> Result<Self, Error> {
        Self::new(id)
    }
}

impl From<LocalId> for String {
    fn from(id: LocalId) -> String {
        id.0
    }
}

/// A local id can say what a record is, so it is not printed.
impl fmt::Debug for LocalId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LocalId(redacted)")
    }
}

/// The collection names the README lists.
pub mod collections {
    pub const CONNECTION_PROFILE: &str = "connection_profile";
    pub const AUTH_PROFILE: &str = "auth_profile";
    pub const PROXY_PROFILE: &str = "proxy_profile";
    pub const SSH_TUNNEL_PROFILE: &str = "ssh_tunnel_profile";
    pub const HOOK_DEFINITION: &str = "hook_definition";
    pub const CONNECTION_FOLDERS: &str = "connection_folders";
    pub const SAVED_VISUAL_QUERY: &str = "saved_visual_query";
    pub const SAVED_DOCUMENT_QUERY: &str = "saved_document_query";
    pub const SAVED_SQL_QUERY: &str = "saved_sql_query";
    pub const SNIPPET: &str = "snippet";
    pub const SAVED_CHART: &str = "saved_chart";
    pub const DASHBOARD: &str = "dashboard";
    pub const GOVERNANCE: &str = "governance";
    pub const PREFERENCES: &str = "preferences";
    pub const KEYBINDINGS: &str = "keybindings";
    pub const SECRET: &str = "secret";
    pub const DEVICE_INFO: &str = "device_info";

    /// Every name above.
    pub const ALL: [&str; 17] = [
        CONNECTION_PROFILE,
        AUTH_PROFILE,
        PROXY_PROFILE,
        SSH_TUNNEL_PROFILE,
        HOOK_DEFINITION,
        CONNECTION_FOLDERS,
        SAVED_VISUAL_QUERY,
        SAVED_DOCUMENT_QUERY,
        SAVED_SQL_QUERY,
        SNIPPET,
        SAVED_CHART,
        DASHBOARD,
        GOVERNANCE,
        PREFERENCES,
        KEYBINDINGS,
        SECRET,
        DEVICE_INFO,
    ];
}

#[cfg(test)]
mod tests;
