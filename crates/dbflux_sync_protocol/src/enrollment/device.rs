//! What a new device says about itself in its request (README "Enrollment").

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{error::Error, limits::MAX_DEVICE_NAME_BYTES};

/// The name a device gives itself, 1 to 64 bytes. Only ever sent sealed.
///
/// Another device chose it, and an app shows it where a person decides whether
/// to trust that device, so it cannot hide or reorder the text around it.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct DeviceName(String);

impl DeviceName {
    pub fn new(name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();

        if name.is_empty() || name.len() > MAX_DEVICE_NAME_BYTES {
            return Err(Error::DeviceNameLength {
                len: name.len(),
                limit: MAX_DEVICE_NAME_BYTES,
            });
        }

        if name.chars().any(is_invisible) {
            return Err(Error::DeviceNameCharacter);
        }

        if name.trim().len() != name.len() {
            return Err(Error::DeviceNameOuterSpace);
        }

        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The controls, line separators and format characters the README lists.
fn is_invisible(character: char) -> bool {
    character.is_control()
        || matches!(
            character,
            '\u{ad}'
                | '\u{61c}'
                | '\u{180e}'
                | '\u{200b}'..='\u{200f}'
                | '\u{2028}'..='\u{202e}'
                | '\u{2060}'..='\u{206f}'
                | '\u{feff}'
                | '\u{fff9}'..='\u{fffb}'
                | '\u{e0000}'..='\u{e007f}'
        )
}

impl TryFrom<String> for DeviceName {
    type Error = Error;

    fn try_from(name: String) -> Result<Self, Error> {
        Self::new(name)
    }
}

impl From<DeviceName> for String {
    fn from(name: DeviceName) -> String {
        name.0
    }
}

impl fmt::Debug for DeviceName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DeviceName({})", self.0)
    }
}

/// The operating system a device says it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum DeviceSystem {
    Linux,
    Macos,
    Windows,
    Other,
}

impl DeviceSystem {
    pub fn as_str(self) -> &'static str {
        match self {
            DeviceSystem::Linux => "linux",
            DeviceSystem::Macos => "macos",
            DeviceSystem::Windows => "windows",
            DeviceSystem::Other => "other",
        }
    }
}

impl TryFrom<String> for DeviceSystem {
    type Error = Error;

    fn try_from(name: String) -> Result<Self, Error> {
        match name.as_str() {
            "linux" => Ok(DeviceSystem::Linux),
            "macos" => Ok(DeviceSystem::Macos),
            "windows" => Ok(DeviceSystem::Windows),
            "other" => Ok(DeviceSystem::Other),
            _ => Err(Error::UnknownDeviceSystem),
        }
    }
}

impl From<DeviceSystem> for String {
    fn from(system: DeviceSystem) -> String {
        system.as_str().to_owned()
    }
}
