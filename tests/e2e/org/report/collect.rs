//! What the runner collects while it runs (story 3.3b): the outcome of every started scenario, from the
//! `ScenarioFinished` value of the `after` hook, and the text of the first step that did not pass, from a writer that
//! sees the step events (the hook does not know the step).
//!
//! The hook and the writer meet at the end of the run: `Collector::started` joins them by feature file and line.

use std::any::Any;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use cucumber::gherkin::{Feature, Scenario};
use cucumber::{Event, World, Writer, cli, event, parser};
use tokio::time::Instant;

use super::{Outage, Started, Window, failure_of};

/// What the world knew when its scenario ended.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Extras {
    pub(crate) producer: Option<String>,
    pub(crate) outage: Option<Outage>,
    pub(crate) notes: Vec<String>,
}

/// A scenario that ended, before the step text is joined.
#[derive(Debug, Clone)]
struct Ended {
    file: String,
    line: usize,
    problem: Option<Problem>,
    extras: Extras,
    duration_ms: u64,
    window: Option<Window>,
}

/// Why a scenario failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Problem {
    pub(crate) message: String,
    /// Set when the failure is not in a step: `before hook`.
    pub(crate) place: Option<&'static str>,
}

#[derive(Debug, Default)]
struct State {
    began: Option<Instant>,
    began_at: Option<jiff::Timestamp>,
    ended: Vec<Ended>,
    steps: BTreeMap<(String, usize), String>,
    parse_errors: Vec<String>,
}

/// Collects the outcomes of the scenarios of a run. Clones share the state.
#[derive(Debug, Clone, Default)]
pub(crate) struct Collector {
    state: Arc<Mutex<State>>,
}

/// The text of a panic payload.
pub(crate) fn payload_text(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            payload
                .downcast_ref::<&str>()
                .map(|text| (*text).to_owned())
        })
        .unwrap_or_else(|| "a panic with a payload that is not text".to_owned())
}

/// The outcome of a scenario from its `ScenarioFinished` value: `None` when it passed. A skipped step fails the run,
/// as in the in-process runner (FR55).
pub(crate) fn problem_of(finished: &event::ScenarioFinished) -> Option<Problem> {
    match finished {
        event::ScenarioFinished::StepPassed => None,
        event::ScenarioFinished::StepSkipped => Some(Problem {
            message: "harness: a step was skipped: no step definition matches it".to_owned(),
            place: None,
        }),
        event::ScenarioFinished::StepFailed(_, _, error) => Some(Problem {
            message: match error {
                event::StepError::Panic(payload) => payload_text(payload.as_ref()),
                event::StepError::NotFound | event::StepError::AmbiguousMatch(_) => {
                    format!("harness: {error}")
                }
            },
            place: None,
        }),
        event::ScenarioFinished::BeforeHookFailed(payload) => Some(Problem {
            message: payload_text(payload.as_ref()),
            place: Some("before hook"),
        }),
    }
}

fn file_of(feature: &Feature) -> String {
    feature
        .path
        .as_deref()
        .and_then(Path::file_name)
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned())
}

impl Collector {
    /// A collector with no scenario.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The `before` hook: the scenario starts now.
    pub(crate) fn begin(&self) {
        let mut state = self.lock();
        state.began = Some(Instant::now());
        state.began_at = Some(jiff::Timestamp::now());
    }

    /// The `after` hook: the scenario ended with `finished`.
    pub(crate) fn end(
        &self,
        feature: &Feature,
        scenario: &Scenario,
        finished: &event::ScenarioFinished,
        extras: Extras,
    ) {
        let mut state = self.lock();
        let began_at = state.began_at.take();
        let duration = state.began.take().map_or(0, |began| {
            u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX)
        });
        state.ended.push(Ended {
            file: file_of(feature),
            line: scenario.position.line,
            problem: problem_of(finished),
            extras,
            duration_ms: duration,
            window: began_at.map(|from| Window {
                from,
                to: jiff::Timestamp::now(),
            }),
        });
    }

    /// The writer that records the steps; hand it to the runner next to the writer that prints.
    pub(crate) fn writer(&self) -> Recording {
        Recording {
            state: Arc::clone(&self.state),
        }
    }

    /// The scenarios that ended, with the step that failed.
    pub(crate) fn started(&self) -> Vec<Started> {
        let state = self.lock();
        state
            .ended
            .iter()
            .map(|ended| {
                let step = ended.problem.as_ref().map(|problem| {
                    problem.place.map_or_else(
                        || {
                            state
                                .steps
                                .get(&(ended.file.clone(), ended.line))
                                .cloned()
                                .unwrap_or_else(|| "a step".to_owned())
                        },
                        str::to_owned,
                    )
                });
                Started {
                    file: ended.file.clone(),
                    line: ended.line,
                    failure: ended
                        .problem
                        .as_ref()
                        .zip(step)
                        .map(|(problem, step)| failure_of(&problem.message, &step)),
                    producer: ended.extras.producer.clone(),
                    outage: ended.extras.outage,
                    notes: ended.extras.notes.clone(),
                    duration_ms: ended.duration_ms,
                    window: ended.window,
                    renamed_from: None,
                }
            })
            .collect()
    }

    /// The feature files that did not parse.
    pub(crate) fn parse_errors(&self) -> Vec<String> {
        self.lock().parse_errors.clone()
    }
}

/// The writer that remembers the first step of a scenario that failed or was skipped.
#[derive(Debug, Clone)]
pub(crate) struct Recording {
    state: Arc<Mutex<State>>,
}

impl Recording {
    fn remember(&self, feature: &Feature, scenario: &Scenario, step: &cucumber::gherkin::Step) {
        let key = (file_of(feature), scenario.position.line);
        let text = format!("{} {}", step.keyword.trim(), step.value);
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .steps
            .entry(key)
            .or_insert(text);
    }

    fn scenario_event<W>(
        &self,
        feature: &Feature,
        scenario: &Scenario,
        inner: &event::Scenario<W>,
    ) {
        if let event::Scenario::Step(step, outcome) | event::Scenario::Background(step, outcome) =
            inner
            && matches!(outcome, event::Step::Failed(..) | event::Step::Skipped)
        {
            self.remember(feature, scenario, step);
        }
    }

    fn record<W>(&self, event: parser::Result<Event<event::Cucumber<W>>>) {
        let event = match event {
            Ok(event) => event.value,
            Err(error) => {
                self.state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .parse_errors
                    .push(error.to_string());
                return;
            }
        };
        let event::Cucumber::Feature(feature, inner) = event else {
            return;
        };
        let scenario = match inner {
            event::Feature::Scenario(scenario, retryable)
            | event::Feature::Rule(_, event::Rule::Scenario(scenario, retryable)) => {
                Some((scenario, retryable))
            }
            event::Feature::Started | event::Feature::Finished | event::Feature::Rule(..) => None,
        };
        if let Some((scenario, retryable)) = scenario {
            self.scenario_event(&feature, &scenario, &retryable.event);
        }
    }
}

impl<W: World> Writer<W> for Recording {
    type Cli = cli::Empty;

    fn handle_event(
        &mut self,
        event: parser::Result<Event<event::Cucumber<W>>>,
        _cli: &Self::Cli,
    ) -> impl Future<Output = ()> {
        self.record(event);
        std::future::ready(())
    }
}
