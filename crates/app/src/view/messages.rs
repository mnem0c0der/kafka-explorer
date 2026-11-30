//! Right pane for a selected topic: the reading controls, the status line,
//! the virtualised message table and, below a draggable split, the detail view.

use std::fmt;

use iced::widget::text::Wrapping;
use iced::widget::{
    Id, button, checkbox, column, combo_box, container, pane_grid, pick_list, responsive, row,
    scrollable, space, text, text_input,
};
use iced::{Alignment, Element, Length};
use kafka_explorer_core::{PartitionBounds, Record};

use crate::app::{App, Message};
use crate::state::columns::{self, COLUMNS};
use crate::state::reading::{DecoderOption, bounds_summary, partition_messages};
use crate::state::{Load, Pane, ReadField, ReadStatus, Reading, StartChoice};
use crate::virtual_list::{ROW_HEIGHT, visible_range};
use crate::{format, state, strings, view};

/// The message table's scrollable, snapped to the top when a new read starts.
pub const TABLE_ID: &str = "messages-table";
/// Characters of the value preview in a row.
const PREVIEW_CHARS: usize = 200;
/// Characters of the key shown in a row.
const KEY_CHARS: usize = 64;
const TEXT_SIZE: f32 = 13.0;
const SMALL_SIZE: f32 = 12.0;
const COL_SPACING: f32 = 8.0;
/// Space between the message table's outline and its header and rows.
const TABLE_OUTLINE_PADDING: f32 = 4.0;
/// Height of the message table's header; its separators take all of it.
const HEADER_H: f32 = 26.0;
/// Width the table's scrollbar takes beside the rows; the header leaves it free.
const SCROLLBAR_W: f32 = 12.0;
/// Rows of the partitions table shown at once; more scroll.
const BOUNDS_ROWS: usize = 6;
const COL_BOUNDS_PARTITION_W: f32 = 56.0;
const COL_BOUNDS_NUMBER_W: f32 = 150.0;
/// Columns, the gaps between them, the row padding and the scrollbar.
const BOUNDS_TABLE_W: f32 =
    COL_BOUNDS_PARTITION_W + 3.0 * COL_BOUNDS_NUMBER_W + 3.0 * COL_SPACING + 12.0 + SCROLLBAR_W;

/// A pick-list option: a value with its on-screen label.
#[derive(Clone, PartialEq)]
struct Choice<T> {
    value: T,
    label: String,
}

impl<T> fmt::Display for Choice<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.label)
    }
}

fn start_choices() -> Vec<Choice<StartChoice>> {
    [
        (StartChoice::Beginning, strings::START_BEGINNING),
        (StartChoice::LastN, strings::START_LAST_N),
        (StartChoice::Offset, strings::START_OFFSET),
        (StartChoice::Timestamp, strings::START_TIMESTAMP),
    ]
    .into_iter()
    .map(|(value, label)| Choice {
        value,
        label: label.to_string(),
    })
    .collect()
}

/// "All", then the partitions from the loaded bounds (and the chosen one, if
/// the bounds do not list it).
fn partition_choices(r: &Reading) -> Vec<Choice<Option<i32>>> {
    let mut ids: Vec<i32> = match &r.bounds {
        Load::Ready(b) => b.iter().map(|b| b.partition).collect(),
        _ => Vec::new(),
    };
    if let Some(p) = r.partition
        && !ids.contains(&p)
    {
        ids.push(p);
        ids.sort_unstable();
    }
    std::iter::once(Choice {
        value: None,
        label: strings::PARTITION_ALL.to_string(),
    })
    .chain(ids.into_iter().map(|p| Choice {
        value: Some(p),
        label: p.to_string(),
    }))
    .collect()
}

pub fn view<'a>(app: &'a App, r: &'a Reading) -> Element<'a, Message> {
    let panes = pane_grid(&app.panes, move |_pane, kind, _maximized| {
        pane_grid::Content::new(match kind {
            Pane::Table => table(r, app.column_widths),
            Pane::Detail => view::detail::view(r),
        })
    })
    .spacing(6)
    .min_size(80)
    .on_resize(8, Message::PaneResized);
    if app.charts_open {
        return column![header(app, r), view::charts::view(app)]
            .spacing(10)
            .padding(8)
            .into();
    }
    column![
        header(app, r),
        controls(r, app.right_width()),
        status_line(r),
        partitions_block(r),
        panes
    ]
    .spacing(6)
    .padding(8)
    .into()
}

/// The topic's name and the decoder list.
fn header<'a>(app: &'a App, r: &'a Reading) -> Element<'a, Message> {
    let decoder = combo_box(
        &app.decoder_options,
        strings::DECODER_SEARCH,
        Some(&DecoderOption(r.decoder.clone())),
        |o: DecoderOption| Message::DecoderChosen(o.0),
    )
    .size(TEXT_SIZE)
    .width(280);
    let tabs = row![
        view::charts::segment(
            strings::TAB_MESSAGES,
            !app.charts_open,
            Message::ShowCharts(false)
        ),
        view::charts::segment(
            strings::TAB_CHARTS,
            app.charts_open,
            Message::ShowCharts(true)
        ),
    ]
    .spacing(2);
    let mut line = row![
        container(text(r.topic.as_str()).size(18).wrapping(Wrapping::None))
            .width(Length::Fill)
            .clip(true),
        tabs,
    ]
    .spacing(8)
    .align_y(Alignment::Center);
    // The decoder matters to the messages only.
    if !app.charts_open {
        line = line
            .push(space().width(8))
            .push(text(strings::DECODER).size(TEXT_SIZE))
            .push(decoder);
    }
    line.into()
}

fn field<'a>(
    hint: &'a str,
    value: &'a str,
    width: f32,
    on_input: impl Fn(String) -> ReadField + 'a,
) -> Element<'a, Message> {
    text_input(hint, value)
        .on_input(move |v| Message::ReadField(on_input(v)))
        .on_submit(Message::ReadStart)
        .size(TEXT_SIZE)
        .width(width)
        .into()
}

/// Start position, partition, filter, follow and the read buttons.
/// The reading controls in one line while the filter field keeps room;
/// on a narrow right side the other controls wrap and the filter takes a
/// line of its own below them.
fn controls(r: &Reading, right_width: f32) -> Element<'_, Message> {
    let starts = start_choices();
    let start_now = starts.iter().find(|c| c.value == r.start).cloned();
    let start = pick_list(starts, start_now, |c: Choice<StartChoice>| {
        Message::ReadField(ReadField::Start(c.value))
    })
    .text_size(TEXT_SIZE);
    let start_field_width = match r.start {
        StartChoice::Beginning => 0.0,
        StartChoice::LastN => 80.0,
        StartChoice::Offset => 110.0,
        StartChoice::Timestamp => 190.0,
    };
    let start_field = match r.start {
        StartChoice::Beginning => None,
        StartChoice::LastN => Some(field(
            strings::LAST_N_HINT,
            &r.last_n,
            start_field_width,
            ReadField::LastN,
        )),
        StartChoice::Offset => Some(field(
            strings::OFFSET_HINT,
            &r.offset,
            start_field_width,
            ReadField::Offset,
        )),
        StartChoice::Timestamp => Some(field(
            strings::TIMESTAMP_HINT,
            &r.timestamp,
            start_field_width,
            ReadField::Timestamp,
        )),
    };
    let partitions = partition_choices(r);
    let partition_now = partitions.iter().find(|c| c.value == r.partition).cloned();
    let partition = pick_list(partitions, partition_now, |c: Choice<Option<i32>>| {
        Message::ReadField(ReadField::Partition(c.value))
    })
    .text_size(TEXT_SIZE);
    let filter = text_input(strings::FILTER_HINT, &r.filter)
        .on_input(|v| Message::ReadField(ReadField::Filter(v)))
        .on_submit(Message::ReadStart)
        .size(TEXT_SIZE)
        .width(Length::Fill);
    let follow = checkbox(r.follow)
        .label(strings::FOLLOW)
        .on_toggle(|on| Message::ReadField(ReadField::Follow(on)))
        .text_size(TEXT_SIZE);
    let small = |label: &'static str| button(text(label).size(TEXT_SIZE));
    let buttons: [Element<'_, Message>; 4] = [
        follow.into(),
        small(strings::READ).on_press(Message::ReadStart).into(),
        small(strings::MORE)
            .style(crate::view::action)
            .on_press_maybe(r.can_more().then_some(Message::ReadMore))
            .into(),
        small(strings::STOP)
            .style(view::stop)
            .on_press_maybe(r.is_reading().then_some(Message::ReadStop))
            .into(),
    ];
    let spacing = if start_field.is_some() { 8.0 } else { 0.0 };
    let head = row![start]
        .extend(start_field)
        .push(text(strings::PARTITION).size(TEXT_SIZE))
        .push(partition)
        .spacing(8)
        .align_y(Alignment::Center);
    if state::layout::filter_fits_in_line(right_width, start_field_width + spacing) {
        head.push(filter)
            .extend(buttons)
            .spacing(8)
            .align_y(Alignment::Center)
            .into()
    } else {
        column![head.extend(buttons).wrap().vertical_spacing(6), filter]
            .spacing(6)
            .into()
    }
}

fn status_label(status: &ReadStatus) -> &'static str {
    match status {
        ReadStatus::Idle => strings::STATUS_IDLE,
        ReadStatus::Running => strings::STATUS_RUNNING,
        ReadStatus::PageEnd => strings::STATUS_PAGE_END,
        ReadStatus::Following => strings::STATUS_FOLLOWING,
        ReadStatus::Finished => strings::STATUS_FINISHED,
        ReadStatus::Failed(_) => strings::STATUS_FAILED,
    }
}

/// Status, counters, window size, evicted rows and the input error.
fn status_line(r: &Reading) -> Element<'_, Message> {
    let mut parts = vec![
        status_label(&r.status).to_string(),
        format!(
            "{} {} / {} {}",
            strings::SCANNED,
            r.scanned,
            strings::MATCHED,
            r.matched
        ),
        format!("{} {}", strings::ROWS_IN_WINDOW, r.window.len()),
    ];
    if r.evicted > 0 {
        parts.push(format!("{} {}", strings::EVICTED, r.evicted));
    }
    let mut line = row![
        text(parts.join("  ·  "))
            .size(SMALL_SIZE)
            .style(text::secondary)
    ]
    .spacing(16);
    if let Some(e) = &r.input_error {
        line = line.push(text(e.as_str()).size(SMALL_SIZE).style(text::danger));
    }
    line.into()
}

/// The partitions block: a heading with the partition count and the total
/// messages that opens a table of every partition's first and last offset.
/// The loading, not-loaded and failed states take the heading's place.
/// Height of the partitions line in every state, so a reload or a state
/// change never moves the table below it.
const BOUNDS_LINE_H: f32 = 24.0;

fn partitions_block(r: &Reading) -> Element<'_, Message> {
    let line = |content: Element<'static, Message>| -> Element<'static, Message> {
        container(content)
            .height(BOUNDS_LINE_H)
            .align_y(Alignment::Center)
            .into()
    };
    let small_button = |label: &'static str, on_press: Message| {
        let style = if matches!(on_press, Message::CancelBounds) {
            crate::view::stop
        } else {
            crate::view::action
        };
        button(text(label).size(SMALL_SIZE))
            .on_press(on_press)
            .style(style)
            .padding([0, 6])
    };
    let note = |line: &'static str| text(line).size(SMALL_SIZE).style(text::secondary);
    // While a reload runs the last bounds stay on screen; only a slow load
    // adds "Loading…" and "Cancel" at the end of the same line.
    let shown: Option<&[PartitionBounds]> = match &r.bounds {
        Load::Idle => {
            return line(
                row![
                    note(strings::NOT_LOADED),
                    small_button(strings::REFRESH, Message::RefreshBounds)
                ]
                .spacing(6)
                .align_y(Alignment::Center)
                .into(),
            );
        }
        Load::Failed(e) => {
            // A long error wraps in the space the retry button leaves.
            return row![
                text(e.clone())
                    .size(SMALL_SIZE)
                    .style(text::danger)
                    .width(Length::Fill),
                small_button(strings::RETRY, Message::RefreshBounds),
            ]
            .spacing(6)
            .align_y(Alignment::Center)
            .into();
        }
        Load::Loading => r.bounds_last.as_deref(),
        Load::Ready(bounds) => Some(bounds),
    };
    let summary = match shown {
        Some(bounds) => {
            let (count, messages) = bounds_summary(bounds);
            text(strings::partitions_summary(count, messages))
        }
        // A new topic: the numbers fill in where the dots are.
        None => text(strings::PARTITIONS_SUMMARY_PENDING).style(text::secondary),
    };
    let mark = if r.bounds_open && shown.is_some() {
        "▾"
    } else {
        "▸"
    };
    let heading = button(
        row![
            text(mark).size(TEXT_SIZE).style(text::secondary),
            summary.size(SMALL_SIZE).wrapping(Wrapping::None),
        ]
        .spacing(6)
        .align_y(Alignment::Center),
    )
    .on_press_maybe(shown.is_some().then_some(Message::ToggleBounds))
    .style(button::text)
    .padding([2, 4]);
    // The slot after the summary always exists, so the line's widgets keep
    // their places whether the loading note is there or not.
    let loading: Element<'_, Message> = if r.bounds == Load::Loading && r.bounds_slow {
        row![
            note(strings::LOADING),
            small_button(strings::CANCEL, Message::CancelBounds)
        ]
        .spacing(6)
        .align_y(Alignment::Center)
        .into()
    } else {
        space().into()
    };
    let top = line(
        row![heading, loading]
            .spacing(10)
            .align_y(Alignment::Center)
            .into(),
    );
    match shown {
        Some(bounds) if r.bounds_open => column![top, bounds_header_row(), bounds_rows(r, bounds)]
            .spacing(2)
            .into(),
        _ => top,
    }
}

fn bounds_header_row<'a>() -> Element<'a, Message> {
    let title = |label: &str, width: f32| number_cell(label.to_string(), width);
    container(
        row![
            title(strings::COL_PARTITION, COL_BOUNDS_PARTITION_W),
            title(strings::COL_FIRST_OFFSET, COL_BOUNDS_NUMBER_W),
            title(strings::COL_LAST_OFFSET, COL_BOUNDS_NUMBER_W),
            title(strings::COL_MESSAGES, COL_BOUNDS_NUMBER_W),
        ]
        .spacing(COL_SPACING),
    )
    .padding(iced::Padding {
        top: 4.0,
        bottom: 4.0,
        left: 6.0,
        right: 6.0 + SCROLLBAR_W,
    })
    .width(BOUNDS_TABLE_W)
    .style(container::secondary)
    .into()
}

/// The partitions near the viewport of a table at most `BOUNDS_ROWS` rows
/// tall; spacers keep the content height exact.
fn bounds_rows<'a>(r: &'a Reading, bounds: &'a [PartitionBounds]) -> Element<'a, Message> {
    let total = bounds.len();
    let height = total.min(BOUNDS_ROWS) as f32 * ROW_HEIGHT;
    let content_h = total as f32 * ROW_HEIGHT;
    let scroll_y = r
        .bounds_scroll_y
        .min((content_h - height).max(0.0))
        .max(0.0);
    let range = visible_range(scroll_y, height, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let content = column![space().height(above)]
        .extend(bounds[range].iter().map(bounds_row))
        .push(space().height(below));
    scrollable(content)
        .spacing(2)
        .width(BOUNDS_TABLE_W)
        .height(height)
        .on_scroll(|v| Message::BoundsScrolled(v.absolute_offset().y))
        .into()
}

fn bounds_row(b: &PartitionBounds) -> Element<'_, Message> {
    let messages = i64::try_from(partition_messages(b)).unwrap_or(i64::MAX);
    container(
        row![
            number_cell(b.partition.to_string(), COL_BOUNDS_PARTITION_W),
            number_cell(format::thousands(b.low), COL_BOUNDS_NUMBER_W),
            number_cell(format::thousands(b.high), COL_BOUNDS_NUMBER_W),
            number_cell(format::thousands(messages), COL_BOUNDS_NUMBER_W),
        ]
        .spacing(COL_SPACING)
        .align_y(Alignment::Center),
    )
    .height(ROW_HEIGHT)
    .padding([0, 6])
    .align_y(Alignment::Center)
    .into()
}

/// A right-aligned cell of the partitions table.
fn number_cell<'a>(content: String, width: f32) -> Element<'a, Message> {
    container(text(content).size(TEXT_SIZE).wrapping(Wrapping::None))
        .clip(true)
        .align_right(width)
        .into()
}

/// The table, or the read error with a retry button in its place.
fn table(r: &Reading, widths: [f32; COLUMNS]) -> Element<'_, Message> {
    if let ReadStatus::Failed(e) = &r.status {
        return container(
            column![
                text(e.as_str()).style(text::danger),
                button(text(strings::RETRY)).on_press(Message::ReadStart),
            ]
            .spacing(8)
            .align_x(Alignment::Center),
        )
        .center(Length::Fill)
        .into();
    }
    let body: Element<'_, Message> = if r.window.is_empty() {
        let note = match r.status {
            ReadStatus::Idle => strings::PRESS_READ,
            ReadStatus::Running => strings::LOADING,
            _ => strings::NO_MESSAGES,
        };
        container(text(note).style(text::secondary))
            .center(Length::Fill)
            .into()
    } else {
        // The height is known only at layout; rows are built for it there.
        responsive(move |size| rows(r, widths, size.height)).into()
    };
    // The same thin outline as the lists; the padding keeps the header's
    // square corners and the scrollbar clear of its rounded ones.
    container(column![header_row(widths), body].height(Length::Fill))
        .padding(TABLE_OUTLINE_PADDING)
        .style(view::list_outline)
        .height(Length::Fill)
        .into()
}

fn cell<'a>(content: String, width: impl Into<Length>) -> Element<'a, Message> {
    container(text(content).size(TEXT_SIZE).wrapping(Wrapping::None))
        .width(width)
        .clip(true)
        .into()
}

/// The column titles with a separator in every gap; a separator is dragged
/// to set the width of the column it borders (left of "Value", the column
/// before it; right of it, "Size") and double-clicked to reset it.
fn header_row<'a>(w: [f32; COLUMNS]) -> Element<'a, Message> {
    let title = |label: &str, width: Length| cell(label.to_string(), width);
    container(
        row![
            title(strings::COL_PARTITION, w[columns::PARTITION].into()),
            view::column_grip(columns::PARTITION),
            title(strings::COL_OFFSET, w[columns::OFFSET].into()),
            view::column_grip(columns::OFFSET),
            title(strings::COL_TIME, w[columns::TIME].into()),
            view::column_grip(columns::TIME),
            title(strings::COL_KEY, w[columns::KEY].into()),
            view::column_grip(columns::KEY),
            title(strings::COL_VALUE, Length::Fill),
            view::column_grip(columns::SIZE),
            title(strings::COL_SIZE, w[columns::SIZE].into()),
        ]
        .height(HEADER_H)
        .align_y(Alignment::Center),
    )
    .padding(iced::Padding {
        top: 0.0,
        bottom: 0.0,
        left: 6.0,
        right: 6.0 + SCROLLBAR_W,
    })
    .width(Length::Fill)
    .style(container::secondary)
    .into()
}

/// The rows near the viewport of a table `height` tall; spacers above and
/// below keep the content height exact. Only these rows are formatted.
fn rows(r: &Reading, widths: [f32; COLUMNS], height: f32) -> Element<'_, Message> {
    let total = r.window.len();
    let content_h = total as f32 * ROW_HEIGHT;
    // The scrollable clamps its offset the same way when the content shrinks.
    let scroll_y = r.scroll_y.min((content_h - height).max(0.0)).max(0.0);
    let range = visible_range(scroll_y, height, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let visible = range.filter_map(|i| r.window.get(i)).map(|record| {
        let selected = r.selected == Some((record.partition, record.offset));
        record_row(record, widths, selected)
    });
    let content = column![space().height(above)]
        .extend(visible)
        .push(space().height(below));
    scrollable(content)
        .id(Id::new(TABLE_ID))
        .spacing(2)
        .height(Length::Fill)
        .on_scroll(|v| Message::TableScrolled(v.absolute_offset().y, v.bounds().height))
        .into()
}

fn record_row(r: &Record, w: [f32; COLUMNS], selected: bool) -> Element<'_, Message> {
    let key = format::key_preview(r.key.as_deref(), KEY_CHARS);
    // The same widths and gaps as the header, so the columns line up; the
    // faint lines in the gaps run on from row to row.
    let content = row![
        cell(r.partition.to_string(), w[columns::PARTITION]),
        view::column_line(),
        cell(r.offset.to_string(), w[columns::OFFSET]),
        view::column_line(),
        cell(format::timestamp(r.timestamp_ms), w[columns::TIME]),
        view::column_line(),
        cell(key, w[columns::KEY]),
        view::column_line(),
        cell(format::preview(&r.value, PREVIEW_CHARS), Length::Fill),
        view::column_line(),
        cell(size_text(r.value_size), w[columns::SIZE]),
    ]
    .height(Length::Fill)
    .align_y(Alignment::Center);
    // The row takes the button's whole height, so its lines meet the next
    // row's; the cells are centred in it.
    button(content)
        .on_press(Message::SelectRecord(r.partition, r.offset))
        .style(if selected {
            button::primary
        } else {
            button::text
        })
        .width(Length::Fill)
        .height(ROW_HEIGHT)
        .padding([0, 6])
        .clip(true)
        .into()
}

/// A byte count in B, KiB or MiB.
fn size_text(bytes: usize) -> String {
    const KIB: f64 = 1024.0;
    let b = bytes as f64;
    if b < KIB {
        format!("{bytes} {}", strings::BYTES)
    } else if b < KIB * KIB {
        format!("{:.1} {}", b / KIB, strings::KIB)
    } else {
        format!("{:.1} {}", b / KIB / KIB, strings::MIB)
    }
}

#[cfg(test)]
mod tests {
    use super::size_text;

    #[test]
    fn sizes_are_human_readable() {
        assert_eq!(size_text(0), "0 B");
        assert_eq!(size_text(1023), "1023 B");
        assert_eq!(size_text(1536), "1.5 KiB");
        assert_eq!(size_text(3 * 1024 * 1024), "3.0 MiB");
    }
}
