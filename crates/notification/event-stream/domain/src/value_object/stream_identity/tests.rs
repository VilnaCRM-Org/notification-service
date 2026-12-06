use super::StreamIdentity;
use crate::value_object::policy_version::PolicyVersion;
use crate::value_object::principal_text::PrincipalText;

#[test]
fn the_unknown_identity_has_no_member() {
    let identity = StreamIdentity::unknown();
    assert_eq!(identity.subject, None);
    assert_eq!(identity.session, None);
    assert_eq!(identity.policy_version, None);
    assert_eq!(identity, StreamIdentity::new(None, None, None));
}

#[test]
fn keeps_the_members_it_is_given() {
    let subject = PrincipalText::new("u1".to_owned()).unwrap();
    let session = PrincipalText::new("s1".to_owned()).unwrap();
    let version = PolicyVersion::from_i64(5).unwrap();
    let identity = StreamIdentity::new(Some(subject.clone()), Some(session.clone()), Some(version));
    assert_eq!(identity.subject, Some(subject));
    assert_eq!(identity.session, Some(session));
    assert_eq!(identity.policy_version, Some(version));
}
