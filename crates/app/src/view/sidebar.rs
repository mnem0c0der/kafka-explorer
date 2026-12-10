//! Left column: profiles and, under a connected one, its topics and groups;
//! below them the "new profile" button and the Protobuf schema folders.

use iced::widget::text::Wrapping;
use iced::widget::{
    button, checkbox, column, container, row, rule, scrollable, space, text, text_input,
};
use iced::{Alignment, Element, Length};

use crate::app::{App, Message};
use crate::state::{ClusterState, Connection, ListKind, Load, Selection};
use crate::virtual_list::{ROW_HEIGHT, visible_range};
use crate::{strings, view};

/// A list this short (in rows) is exactly as tall as its rows; a longer one
/// takes a share of the column's free height and scrolls inside it.
const SHORT_LIST_ROWS: usize = 8;
/// Shares of the free height for the topic and the group list.
const TOPICS_PORTION: u16 = 2;
/// Room between a list's outline and its rows, so a selected row's colour
/// does not run into the outline's rounded corners.
const LIST_PADDING: f32 = 2.0;
const GROUPS_PORTION: u16 = 1;
const ROW_TEXT_SIZE: f32 = 13.0;

pub fn view(app: &App) -> Element<'_, Message> {
    let profiles: Vec<Element<'_, Message>> = app
        .clusters
        .iter()
        .map(|(name, state)| profile(app, name, state))
        .collect();
    let fills = app.sidebar_fills_height();
    let content: Element<'_, Message> = if profiles.is_empty() {
        text(strings::NO_PROFILES).into()
    } else {
        // `column` (unlike `Column::from_vec`) adopts the children's `Fill` width;
        // a `Shrink` column would give the `Fill` header rows zero width.
        let profiles = column(profiles).spacing(12);
        if fills {
            profiles.height(Length::Fill).into()
        } else {
            profiles.into()
        }
    };
    // With a connected profile open, its lists share the column's height and
    // scroll on their own, so the column does not scroll as a whole (one
    // scrollbar per list, none around them). Otherwise there are only the
    // profiles' headers, and the column scrolls if there are many of them.
    // Either way the lists are rebuilt when this switches, since the switch
    // only happens as a profile opens, closes, connects or disconnects.
    let profiles_area: Element<'_, Message> = if fills {
        container(content).padding(8).height(Length::Fill).into()
    } else {
        // `spacing` embeds the scrollbar beside the content instead of over it.
        scrollable(container(content).padding(8))
            .spacing(2)
            .height(Length::Fill)
            .into()
    };
    container(column![profiles_area, rule::horizontal(1), footer(app)])
        .width(app.sidebar_width)
        .height(Length::Fill)
        .into()
}

fn profile<'a>(app: &'a App, name: &'a str, state: &'a ClusterState) -> Element<'a, Message> {
    let arrow = if state.expanded { "▾" } else { "▸" };
    let title = button(text(format!("{arrow} {name}")).wrapping(Wrapping::None))
        .on_press(Message::ToggleProfile(name.to_string()))
        .style(button::text)
        .width(Length::Fill)
        .clip(true);
    type Style = fn(&iced::Theme, button::Status) -> button::Style;
    let (label, action, style): (_, _, Style) = match &state.connection {
        Connection::Disconnected => (
            strings::CONNECT,
            Message::Connect(name.to_string()),
            crate::view::action,
        ),
        Connection::Failed(_) => (
            strings::RETRY,
            Message::Connect(name.to_string()),
            crate::view::action,
        ),
        Connection::NeedsPassword { .. } | Connection::Connecting => (
            strings::CANCEL,
            Message::Disconnect(name.to_string()),
            crate::view::stop,
        ),
        Connection::Connected(_) => (
            strings::DISCONNECT,
            Message::Disconnect(name.to_string()),
            crate::view::stop,
        ),
    };
    let header = row![
        title,
        button(text(strings::EDIT_PROFILE_BUTTON).size(ROW_TEXT_SIZE))
            .on_press(Message::EditProfile(name.to_string()))
            .style(button::text),
        button(text(label).size(ROW_TEXT_SIZE))
            .on_press(action)
            .style(style)
    ]
    .spacing(4)
    .align_y(Alignment::Center);

    let mut body = column![header].spacing(6);
    match &state.connection {
        Connection::NeedsPassword { input } => {
            body = body.push(
                row![
                    text_input(strings::PASSWORD, input)
                        .secure(true)
                        .on_input(move |v| Message::PasswordInput(name.to_string(), v))
                        .on_submit(Message::PasswordSubmit(name.to_string())),
                    button(text(strings::CONNECT).size(ROW_TEXT_SIZE))
                        .on_press(Message::PasswordSubmit(name.to_string())),
                ]
                .spacing(4),
            );
        }
        Connection::Connecting => body = body.push(text(strings::CONNECTING).size(ROW_TEXT_SIZE)),
        Connection::Failed(message) => {
            body = body.push(
                text(message.as_str())
                    .size(ROW_TEXT_SIZE)
                    .style(text::danger),
            );
        }
        Connection::Connected(_) if state.expanded => {
            // The lists take the height left in the column.
            return body
                .push(lists(app, name, state))
                .height(Length::Fill)
                .into();
        }
        Connection::Connected(_) | Connection::Disconnected => {}
    }
    body.into()
}

fn lists<'a>(app: &'a App, name: &'a str, state: &'a ClusterState) -> Element<'a, Message> {
    let search = text_input(strings::SEARCH_TOPICS, &state.topic_search)
        .on_input(move |v| Message::TopicSearch(name.to_string(), v))
        .size(ROW_TEXT_SIZE);
    let internal = checkbox(state.show_internal)
        .label(strings::SHOW_INTERNAL)
        .on_toggle(move |on| Message::ShowInternal(name.to_string(), on))
        .text_size(ROW_TEXT_SIZE);
    let refresh = button(text(strings::REFRESH).size(ROW_TEXT_SIZE))
        .on_press(Message::Refresh(name.to_string()))
        .style(crate::view::action);

    let overview_open =
        matches!(&app.selection, Selection::Overview { profile } if profile == name);
    let overview = button(text(strings::OVERVIEW).size(ROW_TEXT_SIZE))
        .on_press(Message::OpenOverview(name.to_string()))
        .style(if overview_open {
            button::primary
        } else {
            button::secondary
        });

    let selected_topic = match &app.selection {
        Selection::Topic { profile, topic } if profile == name => Some(topic.as_str()),
        _ => None,
    };
    let cancel = || Message::CancelLists(name.to_string());
    let topics = state.visible_topics();
    let topics_list = list_or_status(&state.topics, cancel(), |_| {
        virtual_list(
            topics.len(),
            state.topics_scroll,
            TOPICS_PORTION,
            app.window_height,
            |range| {
                topics[range]
                    .iter()
                    .map(|t| {
                        list_row(
                            &t.name,
                            format!("{} {}", t.partitions, strings::PARTITIONS_SHORT),
                            selected_topic == Some(t.name.as_str()),
                            Message::SelectTopic(name.to_string(), t.name.clone()),
                        )
                    })
                    .collect()
            },
            move |y| Message::ListScrolled(name.to_string(), ListKind::Topics, y),
        )
    });

    let selected_group = match &app.selection {
        Selection::Group { profile, group } if profile == name => Some(group.as_str()),
        _ => None,
    };
    let groups_list = list_or_status(&state.groups, cancel(), |groups| {
        virtual_list(
            groups.len(),
            state.groups_scroll,
            GROUPS_PORTION,
            app.window_height,
            |range| {
                groups[range]
                    .iter()
                    .map(|g| {
                        list_row(
                            &g.name,
                            format!("{} · {} {}", g.state, g.members, strings::MEMBERS_SHORT),
                            selected_group == Some(g.name.as_str()),
                            Message::SelectGroup(name.to_string(), g.name.clone()),
                        )
                    })
                    .collect()
            },
            move |y| Message::ListScrolled(name.to_string(), ListKind::Groups, y),
        )
    });

    column![
        search,
        row![internal, space::horizontal(), overview, refresh]
            .spacing(4)
            .align_y(Alignment::Center),
        section(strings::TOPICS, ready(&state.topics).map(|_| topics.len())),
        topics_list,
        section(strings::GROUPS, ready(&state.groups).map(<[_]>::len)),
        groups_list,
    ]
    .spacing(6)
    .height(Length::Fill)
    .into()
}

fn ready<T>(load: &Load<Vec<T>>) -> Option<&[T]> {
    match load {
        Load::Ready(items) => Some(items),
        _ => None,
    }
}

fn section(title: &str, count: Option<usize>) -> Element<'_, Message> {
    let label = match count {
        Some(n) => format!("{title} ({n})"),
        None => title.to_string(),
    };
    text(label).size(14).into()
}

/// The list when it is loaded and not empty; otherwise a status line. While
/// loading, `cancel` is on the button beside the indicator; after a cancel the
/// list is "not loaded" and "Refresh" above it loads it again.
fn list_or_status<'a, T>(
    load: &'a Load<Vec<T>>,
    cancel: Message,
    list: impl FnOnce(&'a [T]) -> Element<'a, Message>,
) -> Element<'a, Message> {
    match load {
        Load::Idle => text(strings::NOT_LOADED)
            .size(ROW_TEXT_SIZE)
            .style(text::secondary)
            .into(),
        Load::Loading => row![
            text(strings::LOADING).size(ROW_TEXT_SIZE),
            button(text(strings::CANCEL).size(ROW_TEXT_SIZE))
                .on_press(cancel)
                .style(crate::view::stop)
                .padding([0, 6]),
        ]
        .spacing(6)
        .align_y(Alignment::Center)
        .into(),
        Load::Failed(message) => text(message.as_str())
            .size(ROW_TEXT_SIZE)
            .style(text::danger)
            .into(),
        Load::Ready(items) if items.is_empty() => text(strings::EMPTY_LIST)
            .size(ROW_TEXT_SIZE)
            .style(text::secondary)
            .into(),
        Load::Ready(items) => list(items),
    }
}

/// A scrollable list of `total` rows of `ROW_HEIGHT` that builds only the rows
/// near the viewport; spacers above and below keep the content height exact.
///
/// A short list is as tall as its rows; a longer one takes `portion` of the
/// free height and never more than its rows. Its viewport is not known before
/// it scrolls, so the rows are chosen for `viewport_hint` (the window's
/// height), which is at least the real viewport: the rows built then always
/// cover what is on screen, whatever the list's real height.
fn virtual_list<'a>(
    total: usize,
    scroll_y: f32,
    portion: u16,
    viewport_hint: f32,
    rows: impl FnOnce(std::ops::Range<usize>) -> Vec<Element<'a, Message>>,
    on_scroll: impl Fn(f32) -> Message + 'a,
) -> Element<'a, Message> {
    if total == 0 {
        return text(strings::EMPTY_LIST)
            .size(ROW_TEXT_SIZE)
            .style(text::secondary)
            .into();
    }
    let content_h = total as f32 * ROW_HEIGHT;
    let viewport = viewport_hint.max(ROW_HEIGHT).min(content_h);
    // The scrollable clamps its own offset to `content_h - real viewport`;
    // clamping with the larger estimate keeps the built rows above it.
    let scroll_y = scroll_y.min(content_h - viewport).max(0.0);
    let range = visible_range(scroll_y, viewport, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let content = column![space().height(above)]
        .extend(rows(range))
        .push(space().height(below));
    // The outline and its padding come on top of the rows' height.
    let outer_h = content_h + 2.0 * LIST_PADDING;
    let height = if total <= SHORT_LIST_ROWS {
        Length::Fixed(outer_h)
    } else {
        Length::FillPortion(portion)
    };
    container(
        scrollable(content)
            .spacing(2)
            .height(Length::Fill)
            .on_scroll(move |viewport| on_scroll(viewport.absolute_offset().y)),
    )
    .padding(LIST_PADDING)
    .style(view::list_outline)
    .height(height)
    .max_height(outer_h)
    .into()
}

fn list_row<'a>(
    name: &'a str,
    detail: String,
    selected: bool,
    on_press: Message,
) -> Element<'a, Message> {
    let content = row![
        // Long names are cut at the detail column instead of running under it.
        container(text(name).size(ROW_TEXT_SIZE).wrapping(Wrapping::None))
            .width(Length::Fill)
            .clip(true),
        text(detail)
            .size(11)
            .wrapping(Wrapping::None)
            // On the selection's blue, the grey is hard to read: use the
            // button's own text colour there.
            .style(if selected {
                text::default
            } else {
                text::secondary
            }),
    ]
    .spacing(6)
    .align_y(Alignment::Center);
    // A button lays its content out at its top: the container centres the
    // row's line in the row's height.
    button(
        container(content)
            .height(Length::Fill)
            .align_y(Alignment::Center),
    )
    .on_press(on_press)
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

/// The "new profile" button and the schema folders section.
fn footer(app: &App) -> Element<'_, Message> {
    let small = |label: &'static str, message: Message| {
        button(text(label).size(ROW_TEXT_SIZE))
            .on_press(message)
            .style(crate::view::action)
    };
    let dirs: Element<'_, Message> = if app.settings.proto_dirs.is_empty() {
        text(strings::NO_PROTO_DIRS)
            .size(ROW_TEXT_SIZE)
            .style(text::secondary)
            .into()
    } else {
        column(app.settings.proto_dirs.iter().map(|dir| {
            row![
                container(
                    text(dir.display().to_string())
                        .size(11)
                        .wrapping(Wrapping::WordOrGlyph)
                )
                .width(Length::Fill),
                button(text(strings::REMOVE).size(ROW_TEXT_SIZE))
                    .on_press(Message::RemoveProtoDir(dir.clone()))
                    .style(button::text)
                    .padding([0, 6]),
            ]
            .spacing(4)
            .align_y(Alignment::Center)
            .into()
        }))
        .spacing(4)
        .into()
    };
    column![
        small(strings::NEW_PROFILE_BUTTON, Message::NewProfile),
        text(strings::SCHEMAS).size(14),
        dirs,
        row![
            small(strings::ADD_PROTO_DIR, Message::AddProtoDir),
            small(strings::RELOAD_SCHEMAS, Message::ReloadSchemas),
        ]
        .spacing(4),
        schema_status(app),
        rule::horizontal(1),
        view::updates::version_line(app),
    ]
    .spacing(6)
    .padding(8)
    .into()
}

/// The number of loaded types, or the running load with its cancel button.
fn schema_status(app: &App) -> Element<'_, Message> {
    if !app.schemas_loading() {
        return text(format!("{} {}", strings::TYPES_FOUND, app.schema_types))
            .size(ROW_TEXT_SIZE)
            .style(text::secondary)
            .into();
    }
    row![
        text(strings::SCHEMAS_LOADING)
            .size(ROW_TEXT_SIZE)
            .style(text::secondary),
        button(text(strings::CANCEL).size(ROW_TEXT_SIZE))
            .on_press(Message::CancelSchemas)
            .style(crate::view::stop)
            .padding([0, 6]),
    ]
    .spacing(6)
    .align_y(Alignment::Center)
    .into()
}
