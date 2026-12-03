//! `event-types`: checks the event type registry `event-types.yaml` and generates what is derived
//! from it. Run as `cargo run -p xtask --bin event-types -- <command>` (the `make check-event-types`
//! gate does).
//!
//! Exit statuses: 0 nothing to report, 1 the registry or a file derived from it is wrong, 2 the
//! command could not run (usage error, unreadable file).

mod registry;
#[cfg(test)]
mod tests;

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Args, Parser, Subcommand};

use registry::Registry;

const COULD_NOT_RUN: u8 = 2;

#[derive(Debug, Parser)]
#[command(name = "event-types", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Validate the registry, the table of the producer contract and every configured `EVENT_TYPES`
    Check(CheckArgs),
    /// Print the value of `EVENT_TYPES` generated from the registry
    Value(RegistryArgs),
    /// Print the table of the producer contract generated from the registry
    Table(RegistryArgs),
    /// Print the value of `HISTORY_EVENT_TYPES` generated from the registry
    HistoryValue(RegistryArgs),
}

#[derive(Debug, Args)]
struct RegistryArgs {
    /// The registry
    #[arg(long, value_name = "FILE", default_value = "event-types.yaml")]
    registry: PathBuf,
}

#[derive(Debug, Args)]
struct CheckArgs {
    #[command(flatten)]
    registry: RegistryArgs,
    /// The producer contract, whose table must equal the generated one
    #[arg(long, value_name = "FILE", default_value = "docs/producer-contract.md")]
    contract: PathBuf,
    /// A file that may set `EVENT_TYPES` or `HISTORY_EVENT_TYPES`; every name in it must be
    /// registered and every history entry must equal the registry's (repeatable)
    #[arg(long = "config-file", value_name = "FILE")]
    config_files: Vec<PathBuf>,
}

fn main() -> ExitCode {
    run(
        std::env::args_os(),
        &mut io::stdout().lock(),
        &mut io::stderr().lock(),
    )
}

/// Runs the command named by `args` (the program name first) and returns its exit status.
fn run<I, T>(args: I, stdout: &mut dyn Write, stderr: &mut dyn Write) -> ExitCode
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(error) => {
            let text = error.render().to_string();
            return if error.use_stderr() {
                finish(
                    writeln!(stderr, "{}", text.trim_end()).is_ok(),
                    ExitCode::from(COULD_NOT_RUN),
                )
            } else {
                finish(
                    writeln!(stdout, "{}", text.trim_end()).is_ok(),
                    ExitCode::SUCCESS,
                )
            };
        }
    };
    let outcome = match cli.command {
        Command::Check(args) => check(&args),
        Command::Value(args) => {
            load(&args.registry).map(|registry| (registry::event_types_value(&registry), true))
        }
        Command::HistoryValue(args) => {
            load(&args.registry).map(|registry| (registry::history_types_value(&registry), true))
        }
        Command::Table(args) => load(&args.registry)
            .map(|registry| (registry::table(&registry).trim_end().to_owned(), true)),
    };
    match outcome {
        Ok((text, clean)) => finish(
            writeln!(stdout, "{text}").is_ok(),
            if clean {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            },
        ),
        Err(reason) => finish(
            writeln!(stderr, "event-types could not run: {reason}").is_ok(),
            ExitCode::from(COULD_NOT_RUN),
        ),
    }
}

fn finish(written: bool, code: ExitCode) -> ExitCode {
    if written {
        code
    } else {
        ExitCode::from(COULD_NOT_RUN)
    }
}

fn read(path: &std::path::Path) -> Result<String, String> {
    fs::read_to_string(path).map_err(|error| format!("cannot read {}: {error}", path.display()))
}

fn load(path: &std::path::Path) -> Result<Registry, String> {
    registry::parse(&read(path)?)
}

/// The report text and whether the check passed.
fn check(args: &CheckArgs) -> Result<(String, bool), String> {
    let registry = match registry::parse(&read(&args.registry.registry)?) {
        Ok(registry) => registry,
        // A registry that does not parse (an unknown scope, a misspelt member) is a registry problem.
        Err(reason) => return Ok((format!("error: {reason}"), false)),
    };
    let mut problems = registry::check(&registry);
    let contract = read(&args.contract)?;
    match registry::between_markers(&contract) {
        None => problems.push(format!(
            "{} lacks the markers {} and {}",
            args.contract.display(),
            registry::TABLE_START,
            registry::TABLE_END
        )),
        Some(inside) if inside.trim() != registry::table(&registry).trim() => {
            problems.push(format!(
                "the table of {} differs from the registry; replace it with the output of `event-types table`",
                args.contract.display()
            ));
        }
        Some(_) => {}
    }
    for file in &args.config_files {
        let text = read(file)?;
        for name in registry::unregistered(&registry, &text) {
            problems.push(format!(
                "{} sets EVENT_TYPES to `{name}`, which is not in the registry",
                file.display()
            ));
        }
        for problem in registry::history_problems(&registry, &text) {
            problems.push(format!("{} {problem}", file.display()));
        }
    }
    if problems.is_empty() {
        let count = registry.types.len();
        Ok((format!("event type registry valid: {count} type(s)"), true))
    } else {
        let lines: Vec<String> = problems.iter().map(|p| format!("error: {p}")).collect();
        Ok((lines.join("\n"), false))
    }
}
