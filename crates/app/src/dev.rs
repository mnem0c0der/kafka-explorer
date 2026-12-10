//! Debug builds only: a start-up script of UI actions, so screens behind a
//! click can be captured without clicking. `KAFKA_EXPLORER_DEV` holds steps
//! separated by `;`, e.g. `connect:local;wait:3000;select-topic:local/orders`.

use std::time::Duration;

use iced::Task;
use kafka_explorer_core::DecoderChoice;

use crate::app::Message;
use crate::state::metrics::ChartWindow;
use crate::state::tree::NodeId;
use crate::state::{DetailMode, DetailTab, ReadField, StartChoice};

pub const DEV_ENV: &str = "KAFKA_EXPLORER_DEV";
/// `dark` or `light`: the theme to draw with instead of the system's, so both
/// can be captured whatever the system appearance is.
pub const THEME_ENV: &str = "KAFKA_EXPLORER_DEV_THEME";

/// The theme named by `KAFKA_EXPLORER_DEV_THEME`, read once. `None` (the
/// variable unset or unknown) leaves Iced's default, which follows the system
/// appearance: with no theme from the program, `iced_winit` draws with
/// `Theme::default(system mode)` and replaces it on `ThemeChanged`.
pub fn theme(_app: &crate::app::App) -> Option<iced::Theme> {
    static THEME: std::sync::OnceLock<Option<iced::Theme>> = std::sync::OnceLock::new();
    THEME
        .get_or_init(|| {
            let name = std::env::var(THEME_ENV).ok()?;
            let theme = parse_theme(&name);
            if theme.is_none() {
                eprintln!("{THEME_ENV}: expected dark or light, ignored: {name}");
            }
            theme
        })
        .clone()
}

fn parse_theme(name: &str) -> Option<iced::Theme> {
    match name.trim() {
        "dark" => Some(iced::Theme::Dark),
        "light" => Some(iced::Theme::Light),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    Wait(u64),
    /// Drags the divider so the left column is this wide, as a user would.
    SidebarWidth(f32),
    /// Drags the separator of this table column by this many pixels, as a
    /// user would (`column:3:120`; for "Size" a positive one moves it left).
    ColumnBy(usize, f32),
    /// Double click on the separator of this table column.
    ColumnReset(usize),
    Connect(String),
    Toggle(String),
    NewProfile,
    EditProfile(String),
    SelectTopic {
        profile: String,
        topic: String,
    },
    SelectGroup {
        profile: String,
        group: String,
    },
    RefreshLag,
    /// "Refresh" of a profile's lists.
    Refresh(String),
    /// "Cancel" beside a profile's loading lists.
    CancelLists(String),
    /// "Cancel" beside the loading partition bounds.
    CancelBounds,
    /// "Cancel" beside the loading group lag.
    CancelLag,
    /// A click on the partitions heading: opens or closes the table.
    ToggleBounds,
    /// "Overview" of a profile.
    Overview(String),
    /// The "Charts" tab of the open topic or group (`charts:on|off`).
    Charts(bool),
    /// `window:5m|1h`.
    Window(ChartWindow),
    /// `by-partition:on|off`.
    ByPartition(bool),
    /// "What's new" of the notice of a newer version.
    UpdateNotes,
    /// "Check for updates".
    CheckUpdates,
    Read,
    More,
    Stop,
    Field(ReadField),
    Decoder(DecoderChoice),
    SelectRecord {
        partition: i32,
        offset: i64,
    },
    Tab(DetailTab),
    /// "Copy all".
    CopyDetail,
    /// "Tree" / "Text".
    Mode(DetailMode),
    /// A click on the tree row of this node.
    TreeToggle(NodeId),
    TreeExpandAll,
    TreeCollapseAll,
    /// The pager's buttons: the page index from zero, as `Message::DetailPage`
    /// (`page:1` shows "Page 2").
    Page(usize),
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
        "refresh-lag" if arg.is_empty() => Some(Step::RefreshLag),
        "refresh" => named(Step::Refresh),
        "cancel-lists" => named(Step::CancelLists),
        "cancel-bounds" if arg.is_empty() => Some(Step::CancelBounds),
        "cancel-lag" if arg.is_empty() => Some(Step::CancelLag),
        "toggle-bounds" if arg.is_empty() => Some(Step::ToggleBounds),
        "overview" => named(Step::Overview),
        "charts" | "by-partition" => {
            let on = match arg {
                "on" => true,
                "off" => false,
                _ => return None,
            };
            Some(if verb == "charts" {
                Step::Charts(on)
            } else {
                Step::ByPartition(on)
            })
        }
        "window" => match arg {
            "5m" => Some(Step::Window(ChartWindow::FiveMinutes)),
            "1h" => Some(Step::Window(ChartWindow::OneHour)),
            _ => None,
        },
        "sidebar" => arg
            .parse()
            .ok()
            .filter(|w: &f32| w.is_finite())
            .map(Step::SidebarWidth),
        "column" => {
            let (c, by) = arg.split_once(':')?;
            let column: usize = c.parse().ok()?;
            let by: f32 = by.parse().ok()?;
            (column < crate::state::columns::COLUMNS && by.is_finite())
                .then_some(Step::ColumnBy(column, by))
        }
        "column-reset" => arg
            .parse()
            .ok()
            .filter(|&c| c < crate::state::columns::COLUMNS)
            .map(Step::ColumnReset),
        "update-notes" if arg.is_empty() => Some(Step::UpdateNotes),
        "check-updates" if arg.is_empty() => Some(Step::CheckUpdates),
        "read" if arg.is_empty() => Some(Step::Read),
        "more" if arg.is_empty() => Some(Step::More),
        "stop" if arg.is_empty() => Some(Step::Stop),
        "start" => {
            let start = match arg {
                "beginning" => StartChoice::Beginning,
                "last-n" => StartChoice::LastN,
                "offset" => StartChoice::Offset,
                "timestamp" => StartChoice::Timestamp,
                _ => return None,
            };
            Some(Step::Field(ReadField::Start(start)))
        }
        // The text is passed as typed, so invalid input can be shown too.
        "last-n" => Some(Step::Field(ReadField::LastN(arg.to_string()))),
        "offset" => Some(Step::Field(ReadField::Offset(arg.to_string()))),
        "timestamp" => Some(Step::Field(ReadField::Timestamp(arg.to_string()))),
        "filter" => Some(Step::Field(ReadField::Filter(arg.to_string()))),
        "partition" => match arg {
            "all" => Some(Step::Field(ReadField::Partition(None))),
            n => n
                .parse()
                .ok()
                .map(|n| Step::Field(ReadField::Partition(Some(n)))),
        },
        "follow" => match arg {
            "on" => Some(Step::Field(ReadField::Follow(true))),
            "off" => Some(Step::Field(ReadField::Follow(false))),
            _ => None,
        },
        "decoder" => match arg {
            "" => None,
            "auto" => Some(Step::Decoder(DecoderChoice::Auto)),
            "raw" => Some(Step::Decoder(DecoderChoice::ProtobufRaw)),
            t => Some(Step::Decoder(DecoderChoice::Protobuf {
                message_type: t.to_string(),
            })),
        },
        "select-record" => {
            let (p, o) = arg.split_once('/')?;
            Some(Step::SelectRecord {
                partition: p.parse().ok()?,
                offset: o.parse().ok()?,
            })
        }
        "copy-detail" if arg.is_empty() => Some(Step::CopyDetail),
        "mode" => match arg {
            "tree" => Some(Step::Mode(DetailMode::Tree)),
            "text" => Some(Step::Mode(DetailMode::Text)),
            _ => None,
        },
        "tree-toggle" => arg.parse().ok().map(Step::TreeToggle),
        "tree-expand-all" if arg.is_empty() => Some(Step::TreeExpandAll),
        "tree-collapse-all" if arg.is_empty() => Some(Step::TreeCollapseAll),
        "page" => arg.parse().ok().map(Step::Page),
        "tab" => match arg {
            "value" => Some(Step::Tab(DetailTab::Value)),
            "key" => Some(Step::Tab(DetailTab::Key)),
            "headers" => Some(Step::Tab(DetailTab::Headers)),
            _ => None,
        },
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
        Step::RefreshLag => Task::done(Message::RefreshLag),
        Step::Refresh(p) => Task::done(Message::Refresh(p)),
        Step::CancelLists(p) => Task::done(Message::CancelLists(p)),
        Step::CancelBounds => Task::done(Message::CancelBounds),
        Step::CancelLag => Task::done(Message::CancelLag),
        Step::ToggleBounds => Task::done(Message::ToggleBounds),
        Step::Overview(p) => Task::done(Message::OpenOverview(p)),
        Step::Charts(on) => Task::done(Message::ShowCharts(on)),
        Step::Window(w) => Task::done(Message::ChartWindow(w)),
        Step::ByPartition(on) => Task::done(Message::ChartByPartition(on)),
        Step::SidebarWidth(width) => Task::done(Message::SidebarDragStart)
            .chain(Task::done(Message::SidebarDragged(
                width + crate::state::layout::DIVIDER_GRIP / 2.0,
            )))
            .chain(Task::done(Message::SidebarDragEnd)),
        Step::ColumnBy(column, by) => {
            // The separator left of "Size" widens it when moved left.
            let by = if column == crate::state::columns::SIZE {
                -by
            } else {
                by
            };
            Task::done(Message::ColumnDragStart(column))
                .chain(Task::done(Message::ColumnDragged(1000.0)))
                .chain(Task::done(Message::ColumnDragged(1000.0 + by)))
                .chain(Task::done(Message::ColumnDragEnd))
        }
        Step::ColumnReset(column) => Task::done(Message::ColumnReset(column)),
        Step::UpdateNotes => Task::done(Message::UpdateNotes),
        Step::CheckUpdates => Task::done(Message::CheckUpdates),
        Step::Read => Task::done(Message::ReadStart),
        Step::More => Task::done(Message::ReadMore),
        Step::Stop => Task::done(Message::ReadStop),
        Step::Field(field) => Task::done(Message::ReadField(field)),
        Step::Decoder(choice) => Task::done(Message::DecoderChosen(choice)),
        Step::SelectRecord { partition, offset } => {
            Task::done(Message::SelectRecord(partition, offset))
        }
        Step::Tab(tab) => Task::done(Message::DetailTab(tab)),
        Step::CopyDetail => Task::done(Message::CopyDetail),
        Step::Mode(mode) => Task::done(Message::DetailMode(mode)),
        Step::TreeToggle(id) => Task::done(Message::TreeToggle(id)),
        Step::TreeExpandAll => Task::done(Message::TreeExpandAll),
        Step::TreeCollapseAll => Task::done(Message::TreeCollapseAll),
        Step::Page(index) => Task::done(Message::DetailPage(index)),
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
             select-topic:local/orders;select-group:local/billing/v2;refresh-lag;",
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
                Ok(Step::RefreshLag),
            ]
        );
    }

    #[test]
    fn parses_reading_steps() {
        let steps = parse(
            "read;more;stop;start:beginning;start:last-n;start:offset;start:timestamp;\
             last-n:300;offset:42;timestamp:2026-11-26 10:00;partition:all;partition:2;\
             filter:needle;filter:;follow:on;follow:off;decoder:auto;decoder:raw;\
             decoder:shop.v1.Order;select-record:1/77;tab:value;tab:key;tab:headers",
        );
        let f = |field| Ok(Step::Field(field));
        assert_eq!(
            steps,
            vec![
                Ok(Step::Read),
                Ok(Step::More),
                Ok(Step::Stop),
                f(ReadField::Start(StartChoice::Beginning)),
                f(ReadField::Start(StartChoice::LastN)),
                f(ReadField::Start(StartChoice::Offset)),
                f(ReadField::Start(StartChoice::Timestamp)),
                f(ReadField::LastN("300".into())),
                f(ReadField::Offset("42".into())),
                f(ReadField::Timestamp("2026-11-26 10:00".into())),
                f(ReadField::Partition(None)),
                f(ReadField::Partition(Some(2))),
                f(ReadField::Filter("needle".into())),
                f(ReadField::Filter(String::new())),
                f(ReadField::Follow(true)),
                f(ReadField::Follow(false)),
                Ok(Step::Decoder(DecoderChoice::Auto)),
                Ok(Step::Decoder(DecoderChoice::ProtobufRaw)),
                Ok(Step::Decoder(DecoderChoice::Protobuf {
                    message_type: "shop.v1.Order".into()
                })),
                Ok(Step::SelectRecord {
                    partition: 1,
                    offset: 77
                }),
                Ok(Step::Tab(DetailTab::Value)),
                Ok(Step::Tab(DetailTab::Key)),
                Ok(Step::Tab(DetailTab::Headers)),
            ]
        );
    }

    #[test]
    fn parses_refresh_and_cancel_steps() {
        assert_eq!(
            parse(
                "refresh:local;cancel-lists:local;cancel-bounds;cancel-lag;\
                 refresh;cancel-lists;cancel-bounds:x;cancel-lag:x"
            ),
            vec![
                Ok(Step::Refresh("local".into())),
                Ok(Step::CancelLists("local".into())),
                Ok(Step::CancelBounds),
                Ok(Step::CancelLag),
                Err("refresh".into()),
                Err("cancel-lists".into()),
                Err("cancel-bounds:x".into()),
                Err("cancel-lag:x".into()),
            ]
        );
    }

    #[test]
    fn parses_theme_names() {
        assert_eq!(parse_theme("dark"), Some(iced::Theme::Dark));
        assert_eq!(parse_theme(" light "), Some(iced::Theme::Light));
        assert_eq!(parse_theme("Dark"), None);
        assert_eq!(parse_theme(""), None);
    }

    #[test]
    fn parses_toggle_bounds() {
        assert_eq!(
            parse("overview:local;overview;charts:on;charts:x;window:1h;by-partition:off"),
            vec![
                Ok(Step::Overview("local".into())),
                Err("overview".into()),
                Ok(Step::Charts(true)),
                Err("charts:x".into()),
                Ok(Step::Window(ChartWindow::OneHour)),
                Ok(Step::ByPartition(false)),
            ]
        );
        assert_eq!(
            parse("toggle-bounds;toggle-bounds:x"),
            vec![Ok(Step::ToggleBounds), Err("toggle-bounds:x".into())]
        );
        assert_eq!(
            parse("sidebar:420;sidebar:wide;sidebar:NaN"),
            vec![
                Ok(Step::SidebarWidth(420.0)),
                Err("sidebar:wide".into()),
                Err("sidebar:NaN".into())
            ]
        );
        assert_eq!(
            parse("column:3:120;column:4:-20;column:5:10;column:3;column-reset:2;column-reset:9"),
            vec![
                Ok(Step::ColumnBy(3, 120.0)),
                Ok(Step::ColumnBy(4, -20.0)),
                Err("column:5:10".into()),
                Err("column:3".into()),
                Ok(Step::ColumnReset(2)),
                Err("column-reset:9".into())
            ]
        );
    }

    #[test]
    fn parses_copy_detail() {
        assert_eq!(
            parse("copy-detail;copy-detail:x"),
            vec![Ok(Step::CopyDetail), Err("copy-detail:x".into())]
        );
    }

    #[test]
    fn parses_detail_view_steps() {
        assert_eq!(
            parse(
                "mode:tree;mode:text;tree-toggle:7;tree-expand-all;tree-collapse-all;page:0;page:3;\
                 mode:graph;mode;tree-toggle:x;tree-toggle;tree-expand-all:1;tree-collapse-all:1;page:-1;page"
            ),
            vec![
                Ok(Step::Mode(DetailMode::Tree)),
                Ok(Step::Mode(DetailMode::Text)),
                Ok(Step::TreeToggle(7)),
                Ok(Step::TreeExpandAll),
                Ok(Step::TreeCollapseAll),
                Ok(Step::Page(0)),
                Ok(Step::Page(3)),
                Err("mode:graph".into()),
                Err("mode".into()),
                Err("tree-toggle:x".into()),
                Err("tree-toggle".into()),
                Err("tree-expand-all:1".into()),
                Err("tree-collapse-all:1".into()),
                Err("page:-1".into()),
                Err("page".into()),
            ]
        );
    }

    #[test]
    fn malformed_reading_steps_are_returned_as_written() {
        assert_eq!(
            parse(
                "read:x;refresh-lag:now;start:later;partition:two;follow:yes;decoder;decoder:;select-record:1;select-record:a/2;tab:body"
            ),
            vec![
                Err("read:x".into()),
                Err("refresh-lag:now".into()),
                Err("start:later".into()),
                Err("partition:two".into()),
                Err("follow:yes".into()),
                Err("decoder".into()),
                Err("decoder:".into()),
                Err("select-record:1".into()),
                Err("select-record:a/2".into()),
                Err("tab:body".into()),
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
