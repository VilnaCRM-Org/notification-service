use rstest::rstest;

use super::*;

#[rstest]
#[case("test", true)]
#[case("eu-1", true)]
#[case("", false)]
#[case("Test", false)]
#[case("a b", false)]
fn a_deployment_has_a_short_plain_name(#[case] name: &str, #[case] valid: bool) {
    assert_eq!(is_deployment(name), valid);
    assert!(is_deployment(&"a".repeat(MAX_NAME)));
    assert!(!is_deployment(&"a".repeat(MAX_NAME.saturating_add(1))));
}

fn some(value: &str) -> Option<String> {
    Option::from(value.to_owned())
}

#[rstest]
#[case::deployment(some("prod"), some("test"), "test")]
#[case::mode(some("dev"), None, "dev")]
#[case::invalid_deployment(some("dev"), some("Staging of a person"), "dev")]
#[case::invalid_mode(some("Staging of a person"), None, "prod")]
#[case::nothing(None, None, "prod")]
fn the_environment_is_the_deployment_or_the_mode(
    #[case] app_env: Option<String>,
    #[case] deployment_environment: Option<String>,
    #[case] environment: &str,
) {
    let identity = identity(&ServeArgs {
        app_env,
        deployment_environment,
        ..ServeArgs::default()
    });

    assert_eq!(identity.environment, environment);
    assert_eq!(identity.service, "notification-service");
    assert_eq!(identity.release, env!("CARGO_PKG_VERSION"));
}
