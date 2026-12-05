use history_domain::OwnerId;

use super::OwnerKeys;

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

#[test]
fn the_four_keys_of_an_owner_carry_the_owner_as_their_hash_tag() {
    let keys = OwnerKeys::of(&owner("user-42"));

    assert_eq!(keys.ranking, "nh:{user-42}:z");
    assert_eq!(keys.bodies, "nh:{user-42}:b");
    assert_eq!(keys.unread, "nh:{user-42}:u");
    assert_eq!(keys.watermark, "nh:{user-42}:w");
}

#[test]
fn an_owner_of_the_whole_grammar_is_the_whole_tag() {
    let name = "A-z0-9._:-".repeat(12);
    let keys = OwnerKeys::of(&owner(&name));

    for key in [&keys.ranking, &keys.bodies, &keys.unread, &keys.watermark] {
        let tag = key
            .strip_prefix("nh:{")
            .and_then(|rest| rest.split_once('}'))
            .unwrap()
            .0;
        assert_eq!(tag, name);
        assert_eq!(key.matches(['{', '}']).count(), 2);
    }
}

#[test]
fn the_progress_mark_of_a_group_carries_the_group_as_its_hash_tag() {
    assert_eq!(
        super::progress("notification-history"),
        "nh:{progress:notification-history}"
    );
    assert_ne!(super::progress("a"), super::progress("b"));
}

#[test]
fn the_progress_mark_is_no_key_of_an_owner_called_progress() {
    let keys = OwnerKeys::of(&owner("progress:a"));

    for key in [&keys.ranking, &keys.bodies, &keys.unread, &keys.watermark] {
        assert_ne!(*key, super::progress("a"));
    }
}
