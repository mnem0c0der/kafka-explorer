//! Debug builds only: a start-up script of UI actions, so screens behind a
//! click can be captured without clicking. `KAFKA_EXPLORER_DEV` holds steps
//! separated by `;`, e.g. `connect:local;wait:3000;select-topic:local/orders`.

use std::time::Duration;

use iced::Task;

use crate::app::Message;

pub const DEV_ENV: &str = "KAFKA_EXPLORER_DEV";

#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Wait(u64),
    Connect(String),
    Toggle(String),
    NewProfile,
    EditProfile(String),
    SelectTopic { profile: String, topic: String },
    SelectGroup { profile: String, group: String },
}

/// Parses a script; each step is either understood or returned as written.
/// Blank steps are skipped.
pub fn parse(script: &str) -> Vec<Result<Step, String>> {
    script
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| parse_step(s).ok_or_else(|| s.to_string()))
        .collect()
}

fn parse_step(step: &str) -> Option<Step> {
    let (verb, arg) = step.split_once(':').unwrap_or((step, ""));
    let named = |make: fn(String) -> Step| (!arg.is_empty()).then(|| make(arg.to_string()));
    let pair = || {
        arg.split_once('/')
            .filter(|(a, b)| !a.is_empty() && !b.is_empty())
            .map(|(a, b)| (a.to_string(), b.to_string()))
    };
    match verb {
        "wait" => arg.parse().ok().map(Step::Wait),
        "connect" => named(Step::Connect),
        "toggle" => named(Step::Toggle),
        "new-profile" if arg.is_empty() => Some(Step::NewProfile),
        "edit-profile" => named(Step::EditProfile),
        "select-topic" => pair().map(|(profile, topic)| Step::SelectTopic { profile, topic }),
        "select-group" => pair().map(|(profile, group)| Step::SelectGroup { profile, group }),
        _ => None,
    }
}

/// The script from the environment as one chained task; unknown steps are
/// reported on stderr and skipped.
pub fn script_task() -> Task<Message> {
    let Ok(script) = std::env::var(DEV_ENV) else {
        return Task::none();
    };
    parse(&script)
        .into_iter()
        .fold(Task::none(), |task, step| match step {
            Ok(step) => task.chain(step_task(step)),
            Err(bad) => {
                eprintln!("{DEV_ENV}: unknown step skipped: {bad}");
                task
            }
        })
}

fn step_task(step: Step) -> Task<Message> {
    match step {
        Step::Wait(ms) => Task::future(sleep(Duration::from_millis(ms))).discard(),
        Step::Connect(p) => Task::done(Message::Connect(p)),
        Step::Toggle(p) => Task::done(Message::ToggleProfile(p)),
        Step::NewProfile => Task::done(Message::NewProfile),
        Step::EditProfile(p) => Task::done(Message::EditProfile(p)),
        Step::SelectTopic { profile, topic } => Task::done(Message::SelectTopic(profile, topic)),
        Step::SelectGroup { profile, group } => Task::done(Message::SelectGroup(profile, group)),
    }
}

/// Sleeps on its own thread, so no executor thread is blocked.
async fn sleep(duration: Duration) {
    let (tx, rx) = iced::futures::channel::oneshot::channel();
    std::thread::spawn(move || {
        std::thread::sleep(duration);
        let _ = tx.send(());
    });
    let _ = rx.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_known_steps_in_order() {
        let steps = parse(
            "connect:local; wait:3000;toggle:local;new-profile;edit-profile:stage;\
             select-topic:local/orders;select-group:local/billing/v2;",
        );
        assert_eq!(
            steps,
            vec![
                Ok(Step::Connect("local".into())),
                Ok(Step::Wait(3000)),
                Ok(Step::Toggle("local".into())),
                Ok(Step::NewProfile),
                Ok(Step::EditProfile("stage".into())),
                Ok(Step::SelectTopic {
                    profile: "local".into(),
                    topic: "orders".into()
                }),
                Ok(Step::SelectGroup {
                    profile: "local".into(),
                    group: "billing/v2".into()
                }),
            ]
        );
    }

    #[test]
    fn unknown_or_malformed_steps_are_returned_as_written() {
        assert_eq!(
            parse("fly:away;wait:soon;connect;select-topic:local;new-profile:x"),
            vec![
                Err("fly:away".into()),
                Err("wait:soon".into()),
                Err("connect".into()),
                Err("select-topic:local".into()),
                Err("new-profile:x".into()),
            ]
        );
        assert!(parse(" ; ").is_empty());
    }
}
