//! The notice of a newer version, above the window content, and the version
//! line at the bottom of the left column.

use iced::widget::{button, column, container, row, scrollable, space, text};
use iced::{Alignment, Element, Length, Theme};
use kafka_explorer_core::Release;

use crate::app::{App, Message};
use crate::state::updates::CheckOutcome;
use crate::strings;

const TEXT_SIZE: f32 = 13.0;
const SMALL_SIZE: f32 = 12.0;
/// The list of changes scrolls beyond this height.
const NOTES_HEIGHT: f32 = 240.0;

/// The strip announcing the newest version; `None` when there is nothing new.
pub fn notice(app: &App) -> Option<Element<'_, Message>> {
    let release = app.updates.notice()?;
    let small = |label, message| {
        button(text(label).size(TEXT_SIZE))
            .on_press(message)
            .padding([2, 8])
    };
    let notes_label = if app.updates.notes_open {
        strings::HIDE_CHANGES
    } else {
        strings::WHATS_NEW
    };
    let bar = row![
        text(strings::update_available(release.version)).size(TEXT_SIZE),
        space::horizontal(),
        small(notes_label, Message::UpdateNotes).style(button::secondary),
        small(strings::OPEN_RELEASE, Message::OpenRelease).style(crate::view::action),
        small(strings::CLOSE_MARK, Message::DismissUpdate).style(button::text),
    ]
    .spacing(6)
    .align_y(Alignment::Center);
    let mut content = column![bar].spacing(8);
    if app.updates.notes_open {
        let releases = column(app.updates.newer.iter().map(changes)).spacing(12);
        content = content.push(
            container(
                scrollable(container(releases).width(Length::Fill))
                    .spacing(4)
                    .width(Length::Fill),
            )
            .max_height(NOTES_HEIGHT),
        );
    }
    Some(
        container(content)
            .padding([6, 12])
            .width(Length::Fill)
            .style(strip)
            .into(),
    )
}

/// A shade off the window's background: noticeable, but not an alarm.
fn strip(theme: &Theme) -> container::Style {
    let shade = theme.extended_palette().background.weaker;
    container::Style {
        background: Some(shade.color.into()),
        text_color: Some(shade.text),
        ..container::Style::default()
    }
}

/// A version, its date and what changed in it.
fn changes(release: &Release) -> Element<'_, Message> {
    let heading = row![
        text(release.version.to_string()).size(14),
        text(release.date.as_str())
            .size(SMALL_SIZE)
            .style(text::secondary),
    ]
    .spacing(8)
    .align_y(Alignment::Center);
    let sections = release.sections.iter().map(|s| {
        let items = s.items.iter().map(|item| {
            row![
                text(strings::BULLET).size(TEXT_SIZE),
                text(item.as_str()).size(TEXT_SIZE).width(Length::Fill),
            ]
            .spacing(6)
            .into()
        });
        column![
            text(s.title.as_str())
                .size(SMALL_SIZE)
                .style(text::secondary),
            column(items).spacing(2),
        ]
        .spacing(2)
        .into()
    });
    column![heading, column(sections).spacing(6)]
        .spacing(4)
        .into()
}

/// The running version and "Check for updates" with its outcome.
pub fn version_line(app: &App) -> Element<'_, Message> {
    let note = |t: &'static str| text(t).size(SMALL_SIZE).style(text::secondary);
    let label = if app.updates.checking {
        strings::CHECKING_UPDATES
    } else {
        strings::CHECK_UPDATES
    };
    let check = button(text(label).size(SMALL_SIZE))
        .on_press_maybe((!app.updates.checking).then_some(Message::CheckUpdates))
        .style(button::text)
        .padding(0);
    let line = row![
        text(strings::version(app.updates.current))
            .size(SMALL_SIZE)
            .style(text::secondary),
        space::horizontal(),
        check,
    ]
    .align_y(Alignment::Center);
    match &app.updates.outcome {
        None => line.into(),
        Some(CheckOutcome::UpToDate) => column![line, note(strings::UP_TO_DATE)].into(),
        Some(CheckOutcome::Failed(e)) => column![
            line,
            text(strings::check_failed(e))
                .size(SMALL_SIZE)
                .style(text::danger),
        ]
        .into(),
    }
}
