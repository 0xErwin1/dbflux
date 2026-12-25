use dbflux_sync_protocol::{
    AccountId, DeviceEntry, DeviceId, DeviceName, DeviceRole, DeviceSystem, EnrollmentReply,
    EnrollmentRequest, Hash, Head, PublicKey, SpaceHeads, SpaceId,
};
use uuid::Uuid;

use super::CheckCode;

fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

fn bytes(start: u8) -> [u8; 32] {
    std::array::from_fn(|index| start + index as u8)
}

/// The inputs of the README vectors.
fn request() -> EnrollmentRequest {
    EnrollmentRequest {
        device: DeviceEntry {
            device_id: DeviceId::new(uuid(0x22)),
            sign_public: PublicKey::new(bytes(0)),
            kem_public: PublicKey::new(bytes(32)),
            role: DeviceRole::Full,
        },
        name: DeviceName::new("Phone").unwrap(),
        system: DeviceSystem::Linux,
    }
}

fn reply() -> EnrollmentReply {
    EnrollmentReply {
        account_id: AccountId::new(uuid(0x11)),
        identity_head: Head {
            seq: 3,
            hash: Hash::new(bytes(64)),
        },
        spaces: Vec::new(),
    }
}

fn of_request(request: &EnrollmentRequest) -> String {
    CheckCode::of_request(request).unwrap().to_string()
}

fn of_reply(reply: &EnrollmentReply) -> String {
    CheckCode::of_reply(reply).unwrap().to_string()
}

#[test]
fn the_device_code_is_that_of_the_readme() {
    assert_eq!(of_request(&request()), "G0VB93HCPGZ39BPF");
}

#[test]
fn the_account_code_is_that_of_the_readme() {
    assert_eq!(of_reply(&reply()), "5QEC4WC8Q4V6KYC3");
}

// K1: the sender chooses the `device_id`, so it says nothing about the keys.
#[test]
fn two_requests_with_the_same_device_id_and_other_keys_give_other_codes() {
    let genuine = request();
    let mut forged = genuine.clone();
    forged.device.sign_public = PublicKey::new([7; 32]);
    forged.device.kem_public = PublicKey::new([8; 32]);

    assert_eq!(genuine.device.device_id, forged.device.device_id);
    assert_ne!(of_request(&genuine), of_request(&forged));
}

#[test]
fn each_field_of_the_device_changes_its_code() {
    let genuine = of_request(&request());

    let mut other = request();
    other.device.device_id = DeviceId::new(uuid(0x23));
    assert_ne!(of_request(&other), genuine);

    let mut other = request();
    other.device.sign_public = PublicKey::new(bytes(1));
    assert_ne!(of_request(&other), genuine);

    let mut other = request();
    other.device.kem_public = PublicKey::new(bytes(33));
    assert_ne!(of_request(&other), genuine);
}

#[test]
fn the_name_and_the_system_are_not_in_the_device_code() {
    let mut other = request();
    other.name = DeviceName::new("Tablet").unwrap();
    other.system = DeviceSystem::Macos;

    assert_eq!(of_request(&other), of_request(&request()));
}

#[test]
fn the_account_and_each_part_of_the_head_change_the_account_code() {
    let genuine = of_reply(&reply());

    let mut other = reply();
    other.account_id = AccountId::new(uuid(0x12));
    assert_ne!(of_reply(&other), genuine);

    let mut other = reply();
    other.identity_head.seq = 4;
    assert_ne!(of_reply(&other), genuine);

    let mut other = reply();
    other.identity_head.hash = Hash::new(bytes(65));
    assert_ne!(of_reply(&other), genuine);
}

#[test]
fn the_spaces_of_a_reply_are_not_in_the_account_code() {
    let head = Head {
        seq: 1,
        hash: Hash::new([9; 32]),
    };
    let mut other = reply();
    other.spaces.push(SpaceHeads {
        space_id: SpaceId::new(uuid(0x33)),
        space_head: head,
        feed_head: head,
    });

    assert_eq!(of_reply(&other), of_reply(&reply()));
}

#[test]
fn a_code_is_16_characters_of_the_enrollment_alphabet_in_uppercase() {
    for text in [of_request(&request()), of_reply(&reply())] {
        assert_eq!(text.len(), 16);
        assert!(
            text.chars()
                .all(|character| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(character))
        );
    }
}
