//! End-to-end suite: the Gherkin runner for the features of the repository.

#[cfg(test)]
mod steps;
#[cfg(test)]
mod wire;
#[cfg(test)]
mod world;

use cucumber::World as _;
use world::AppWorld;

#[tokio::main]
async fn main() {
    // The warnings of the nodes (a failed round of the history, a failed call of the broker or of
    // the store) go to stderr, so that a failed run shows them; `RUST_LOG` widens or narrows them.
    // A subscriber that is already installed is left in place.
    drop(
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                    tracing_subscriber::EnvFilter::new("warn,krafka=error,redis=off")
                }),
            )
            .with_writer(std::io::stderr)
            .try_init(),
    );
    AppWorld::cucumber()
        .max_concurrent_scenarios(8)
        // Every skipped step fails the run, also in a scenario, rule or feature tagged `@allow.skipped`, which
        // the plain `fail_on_skipped()` would let pass (FR55).
        .fail_on_skipped_with(|_feature, _rule, _scenario| true)
        .after(|_feature, _rule, _scenario, _event, world| {
            Box::pin(async move {
                if let Some(world) = world {
                    world.end_event_stream().await;
                }
            })
        })
        .run_and_exit(concat!(env!("CARGO_MANIFEST_DIR"), "/../../features"))
        .await;
}
