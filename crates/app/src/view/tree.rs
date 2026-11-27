//! The field tree of a JSON-shaped value: a virtualised list of rows of fixed
//! height, indented by depth, with a mark on every object and array that
//! opens or closes it.

use iced::widget::text::Wrapping;
use iced::widget::{Id, button, column, container, responsive, row, scrollable, space, text};
use iced::{Alignment, Element, Font, Length};

use super::json_highlight::{self, Token};
use crate::app::Message;
use crate::state::detail::TREE_ID;
use crate::state::tree::{RowKind, Tree, TreeRow};
use crate::strings;
use crate::virtual_list::{ROW_HEIGHT, visible_range};

const TEXT_SIZE: f32 = 13.0;
/// Width of one level of indentation.
const INDENT: f32 = 18.0;
/// Width of the open/closed mark.
const MARK_W: f32 = 14.0;

pub fn view(tree: &Tree, scroll_y: f32) -> Element<'_, Message> {
    // The height is known only at layout; rows are built for it there.
    responsive(move |size| rows(tree, scroll_y, size.height)).into()
}

/// The rows near the viewport; spacers above and below keep the content
/// height exact. Only these rows become widgets.
fn rows(tree: &Tree, scroll_y: f32, height: f32) -> Element<'_, Message> {
    let all = tree.rows();
    let total = all.len();
    let content_h = total as f32 * ROW_HEIGHT;
    // The scrollable clamps its offset the same way when the content shrinks.
    let scroll_y = scroll_y.min((content_h - height).max(0.0)).max(0.0);
    let range = visible_range(scroll_y, height, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let content = column![space().height(above)]
        .extend(all[range].iter().map(tree_row))
        .push(space().height(below));
    scrollable(content)
        .id(Id::new(TREE_ID))
        .spacing(2)
        .width(Length::Fill)
        .height(Length::Fill)
        .on_scroll(|v| Message::TreeScrolled(v.absolute_offset().y, v.bounds().height))
        .into()
}

fn mono<'a>(content: impl text::IntoFragment<'a>) -> iced::widget::Text<'a> {
    text(content)
        .font(Font::MONOSPACE)
        .size(TEXT_SIZE)
        .wrapping(Wrapping::None)
}

fn coloured<'a>(content: impl text::IntoFragment<'a>, token: Token) -> iced::widget::Text<'a> {
    mono(content).style(move |theme| text::Style {
        color: Some(json_highlight::color(token, theme)),
    })
}

fn tree_row(r: &TreeRow) -> Element<'_, Message> {
    let indent = space().width(INDENT * f32::from(r.depth));
    let (summary, toggles) = match &r.kind {
        RowKind::Object { len } => (Some(format!("{{{len}}}")), *len > 0),
        RowKind::Array { len } => (Some(format!("[{len}]")), *len > 0),
        RowKind::Scalar(_) | RowKind::More { .. } => (None, false),
    };
    let mark = match (toggles, r.expanded) {
        (true, true) => "▾",
        (true, false) => "▸",
        _ => "",
    };
    let mut line = row![
        indent,
        container(mono(mark).style(text::secondary)).width(MARK_W)
    ]
    .spacing(6)
    .align_y(Alignment::Center);
    if let RowKind::More { hidden } = r.kind {
        let more = button(text(strings::tree_more(hidden)).size(TEXT_SIZE - 1.0))
            .on_press(Message::TreeShowMore(r.id))
            .style(crate::view::action)
            .padding([1, 8]);
        return fixed(line.push(more));
    }
    if let Some(label) = &r.label {
        let name = coloured(label.as_str(), Token::Key);
        line = match r.kind {
            RowKind::Scalar(_) => line.push(row![name, mono(":")]),
            _ => line.push(name),
        };
    }
    line = match (&r.kind, summary) {
        (RowKind::Scalar(v), _) => line.push(coloured(v.as_str(), json_highlight::scalar_token(v))),
        (_, Some(summary)) => line.push(mono(summary).style(text::secondary)),
        _ => line,
    };
    if toggles {
        // Centred like the plain rows: a button lays its content out at the top.
        button(
            container(line)
                .height(Length::Fill)
                .align_y(Alignment::Center),
        )
        .on_press(Message::TreeToggle(r.id))
        .style(button::text)
        .width(Length::Fill)
        .height(ROW_HEIGHT)
        .padding([0, 6])
        .clip(true)
        .into()
    } else {
        fixed(line)
    }
}

/// A row that is not clicked: same height and padding as a button row.
fn fixed<'a>(line: iced::widget::Row<'a, Message>) -> Element<'a, Message> {
    container(line)
        .width(Length::Fill)
        .height(ROW_HEIGHT)
        .padding([0, 6])
        .align_y(Alignment::Center)
        .clip(true)
        .into()
}
