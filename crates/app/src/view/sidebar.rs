//! Left column: profiles and, under a connected one, its topics and groups;
//! below them the "new profile" button and the Protobuf schema folders.

use iced::widget::text::Wrapping;
use iced::widget::{
    button, checkbox, column, container, keyed_column, row, rule, scrollable, space, text,
    text_input,
};
use iced::{Alignment, Element, Length};

use crate::app::{App, Message};
use crate::state::{ClusterState, Connection, ListKind, Load, Selection};
use crate::strings;
use crate::virtual_list::{ROW_HEIGHT, visible_range};

pub const WIDTH: f32 = 260.0;
/// Tallest a topic or group list gets before it scrolls on its own.
const MAX_LIST_HEIGHT: f32 = 320.0;
const ROW_TEXT_SIZE: f32 = 13.0;

pub fn view(app: &App) -> Element<'_, Message> {
    let content: Element<'_, Message> = if app.clusters.is_empty() {
        text(strings::NO_PROFILES).into()
    } else {
        // Keyed by profile, so a profile's widget state (its lists' scroll
        // offsets) stays with it when a profile before it is created or
        // deleted, matching `topics_scroll`/`groups_scroll`. The width is set
        // explicitly: a `Shrink` column would give the `Fill` header rows
        // zero width.
        keyed_column(
            app.clusters
                .iter()
                .map(|(name, state)| (profile_key(name), profile(app, name, state))),
        )
        .spacing(12)
        .width(Length::Fill)
        .into()
    };
    // `spacing` embeds the scrollbars beside the content instead of over it.
    container(column![
        scrollable(container(content).padding(8))
            .spacing(2)
            .height(Length::Fill),
        rule::horizontal(1),
        footer(app),
    ])
    .width(WIDTH)
    .height(Length::Fill)
    .into()
}

/// A stable key of the profile `name` for `keyed_column`.
fn profile_key(name: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::hash::DefaultHasher::new();
    name.hash(&mut hasher);
    hasher.finish()
}

fn profile<'a>(app: &'a App, name: &'a str, state: &'a ClusterState) -> Element<'a, Message> {
    let arrow = if state.expanded { "▾" } else { "▸" };
    let title = button(text(format!("{arrow} {name}")).wrapping(Wrapping::None))
        .on_press(Message::ToggleProfile(name.to_string()))
        .style(button::text)
        .width(Length::Fill)
        .clip(true);
    let (label, action) = match &state.connection {
        Connection::Disconnected => (strings::CONNECT, Message::Connect(name.to_string())),
        Connection::Failed(_) => (strings::RETRY, Message::Connect(name.to_string())),
        Connection::NeedsPassword { .. } | Connection::Connecting => {
            (strings::CANCEL, Message::Disconnect(name.to_string()))
        }
        Connection::Connected(_) => (strings::DISCONNECT, Message::Disconnect(name.to_string())),
    };
    let header = row![
        title,
        button(text(strings::EDIT_PROFILE_BUTTON).size(ROW_TEXT_SIZE))
            .on_press(Message::EditProfile(name.to_string()))
            .style(button::text),
        button(text(label).size(ROW_TEXT_SIZE))
            .on_press(action)
            .style(button::secondary)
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
        Connection::Connected(_) if state.expanded => body = body.push(lists(app, name, state)),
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
        .style(button::secondary);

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
        row![internal, space::horizontal(), refresh].align_y(Alignment::Center),
        section(strings::TOPICS, ready(&state.topics).map(|_| topics.len())),
        topics_list,
        section(strings::GROUPS, ready(&state.groups).map(<[_]>::len)),
        groups_list,
    ]
    .spacing(6)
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
/// list is "not loaded" and «Обновить» above it loads it again.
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
                .style(button::secondary)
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
fn virtual_list<'a>(
    total: usize,
    scroll_y: f32,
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
    let height = content_h.min(MAX_LIST_HEIGHT);
    // The scrollable clamps its offset the same way when the list shrinks.
    let scroll_y = scroll_y.min(content_h - height).max(0.0);
    let range = visible_range(scroll_y, height, total);
    let above = range.start as f32 * ROW_HEIGHT;
    let below = (total - range.end) as f32 * ROW_HEIGHT;
    let content = column![space().height(above)]
        .extend(rows(range))
        .push(space().height(below));
    scrollable(content)
        .spacing(2)
        .height(height)
        .on_scroll(move |viewport| on_scroll(viewport.absolute_offset().y))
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
            .style(button::secondary)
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
            .style(button::secondary)
            .padding([0, 6]),
    ]
    .spacing(6)
    .align_y(Alignment::Center)
    .into()
}

#[cfg(test)]
mod tests {
    use iced::advanced::widget::{Tree, tree};
    use iced::widget::{scrollable, text};
    use iced::{Element, Theme};
    use kafka_explorer_core::{Cluster, GroupSummary, TopicSummary};

    use super::view;
    use crate::app::Message;
    use crate::app::test_support::{TestApp, app_with, fill_plain_form, plain};
    use crate::state::{Connection, Load};

    /// Stands in for one list's scroll state: it stays on the tree node it
    /// was put on, so it shows where that node went after a diff.
    #[derive(Debug, PartialEq)]
    struct Marker(&'static str);

    /// Shows `name` as connected and expanded, with both lists loaded.
    fn show_lists(a: &mut TestApp, name: &str) {
        let cluster = Cluster::offline(&plain(name)).unwrap();
        let c = a.clusters.get_mut(name).unwrap();
        c.connection = Connection::Connected(cluster);
        c.expanded = true;
        c.topics = Load::Ready(
            (0..50)
                .map(|i| TopicSummary {
                    name: format!("t{i}"),
                    partitions: 1,
                    internal: false,
                })
                .collect(),
        );
        c.groups = Load::Ready(
            (0..50)
                .map(|i| GroupSummary {
                    name: format!("g{i}"),
                    state: "Empty".into(),
                    members: 0,
                })
                .collect(),
        );
    }

    /// Paths (child indices from the root) to the scrollables of `tree`,
    /// depth first: the sidebar's own, then each shown profile's topic and
    /// group lists in order.
    fn scrollables(tree: &Tree) -> Vec<Vec<usize>> {
        let probe: Element<'_, Message, Theme, iced::Renderer> = scrollable(text("")).into();
        let tag = Tree::new(&probe).tag;
        fn walk(node: &Tree, tag: tree::Tag, path: &mut Vec<usize>, found: &mut Vec<Vec<usize>>) {
            if node.tag == tag {
                found.push(path.clone());
            }
            for (i, child) in node.children.iter().enumerate() {
                path.push(i);
                walk(child, tag, path, found);
                path.pop();
            }
        }
        let mut found = Vec::new();
        walk(tree, tag, &mut Vec::new(), &mut found);
        found
    }

    fn node_at<'t>(tree: &'t mut Tree, path: &[usize]) -> &'t mut Tree {
        path.iter().fold(tree, |node, &i| &mut node.children[i])
    }

    fn marker(node: &Tree) -> Option<&Marker> {
        match &node.state {
            tree::State::Some(state) => state.downcast_ref::<Marker>(),
            tree::State::None => None,
        }
    }

    #[test]
    fn a_profiles_list_state_follows_it_when_a_profile_before_it_is_deleted() {
        let mut a = app_with(vec![plain("a"), plain("b")]);
        show_lists(&mut a, "a");
        show_lists(&mut a, "b");
        let mut tree = Tree::new(&view(&a));
        let lists = scrollables(&tree);
        // The sidebar, a's topics and groups, b's topics and groups.
        assert_eq!(lists.len(), 5);
        node_at(&mut tree, &lists[3]).state = tree::State::new(Marker("b-topics"));
        let _ = a.update(Message::DeleteProfile("a".into()));
        assert_eq!(a.clusters.keys().collect::<Vec<_>>(), ["b"]);
        tree.diff(&view(&a));
        let lists = scrollables(&tree);
        assert_eq!(lists.len(), 3);
        assert_eq!(
            marker(node_at(&mut tree, &lists[1])),
            Some(&Marker("b-topics"))
        );
    }

    #[test]
    fn a_profiles_list_state_follows_it_when_a_profile_is_created_before_it() {
        let mut a = app_with(vec![plain("b")]);
        show_lists(&mut a, "b");
        let mut tree = Tree::new(&view(&a));
        let lists = scrollables(&tree);
        assert_eq!(lists.len(), 3);
        node_at(&mut tree, &lists[1]).state = tree::State::new(Marker("b-topics"));
        let _ = a.update(Message::NewProfile);
        fill_plain_form(&mut a, "a");
        let _ = a.update(Message::FormSave);
        assert_eq!(a.clusters.keys().collect::<Vec<_>>(), ["a", "b"]);
        show_lists(&mut a, "a");
        tree.diff(&view(&a));
        let lists = scrollables(&tree);
        assert_eq!(lists.len(), 5);
        // a's lists are new; b's keep b's state.
        assert_eq!(marker(node_at(&mut tree, &lists[1])), None);
        assert_eq!(
            marker(node_at(&mut tree, &lists[3])),
            Some(&Marker("b-topics"))
        );
    }
}
