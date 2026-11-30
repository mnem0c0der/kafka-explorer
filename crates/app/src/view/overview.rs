//! The cluster overview: totals, messages in and processed over time, the
//! busiest topics and the groups with the most lag.

use iced::widget::text::Wrapping;
use iced::widget::{column, container, row, scrollable, space, text};
use iced::{Alignment, Element, Length};

use super::charts::{
    figure, health_label, health_style, rate_points, rate_text, span, titled_chart, window_switch,
};
use crate::app::{App, Message};
use crate::state::monitor::{Data, GroupRow, Monitor, OverviewStats, TopicRow, health};
use crate::{format, strings};

const TEXT_SIZE: f32 = 13.0;
const SMALL_SIZE: f32 = 12.0;
/// Rows of a table; the rest are summarised under it.
const MAX_ROWS: usize = 100;
const NUMBER_W: f32 = 84.0;
const TREND_W: f32 = 110.0;

pub fn view(app: &App) -> Element<'_, Message> {
    let Some(Monitor {
        data: Data::Overview(o),
        ..
    }) = &app.monitor
    else {
        return space().into();
    };
    let m = app.monitor.as_ref().expect("checked above");
    let window = span(m.window);
    let header = row![
        column![
            text(strings::CLUSTER_OVERVIEW).size(18),
            text(m.profile.as_str())
                .size(SMALL_SIZE)
                .style(text::secondary),
        ]
        .spacing(2),
        space::horizontal(),
        window_switch(m.window),
    ]
    .align_y(Alignment::Center);

    let count = |n: usize| {
        if o.sampled {
            format::thousands_unsigned(n as u64)
        } else {
            strings::NO_VALUE.to_string()
        }
    };
    let lag = o.lag.last();
    let state = health(o.lag.change_since(window.0), lag.unwrap_or(0));
    let tiles = row![
        tile(strings::TOPICS, count(o.topics.len())),
        tile(strings::PARTITIONS, count(o.partitions)),
        tile(strings::GROUPS, count(o.groups.len())),
        tile(strings::INCOMING, rate_text(o.incoming.latest_rate())),
        tile(strings::CONSUMED, rate_text(o.consumed.latest_rate())),
        container(
            column![
                text(strings::TOTAL_LAG)
                    .size(SMALL_SIZE)
                    .style(text::secondary),
                row![
                    text(lag.map_or_else(|| strings::NO_VALUE.to_string(), format::thousands))
                        .size(20),
                    text(health_label(state))
                        .size(SMALL_SIZE)
                        .style(health_style(state)),
                ]
                .spacing(8)
                .align_y(Alignment::End),
            ]
            .spacing(2),
        )
        .padding(10)
        .width(Length::FillPortion(2))
        .style(crate::view::list_outline),
    ]
    .spacing(8);

    let chart = titled_chart(
        strings::CHART_CLUSTER_RATES,
        vec![
            (
                strings::INCOMING.to_string(),
                rate_points(&o.incoming, window.0),
            ),
            (
                strings::CONSUMED.to_string(),
                rate_points(&o.consumed, window.0),
            ),
        ],
        window,
        strings::RATE_UNIT,
        Length::Fixed(220.0),
    );

    let mut body = column![header, tiles, chart].spacing(10);
    if !o.sampled {
        body = body.push(
            text(strings::LOADING)
                .size(SMALL_SIZE)
                .style(text::secondary),
        );
    } else if o.incoming.len() < 2 {
        body = body.push(
            text(strings::MEASURING)
                .size(SMALL_SIZE)
                .style(text::secondary),
        );
    }
    if let Some(e) = &m.error {
        body = body.push(text(e.as_str()).size(SMALL_SIZE).style(text::danger));
    }
    body = body
        .push(
            row![topics_table(o, window.0), groups_table(o, window.0)]
                .spacing(12)
                .height(Length::Fill),
        )
        .push(
            text(strings::OVERVIEW_NOTE)
                .size(SMALL_SIZE)
                .style(text::secondary),
        );
    body.padding(8).height(Length::Fill).into()
}

fn tile<'a>(caption: &'a str, value: String) -> Element<'a, Message> {
    container(figure(caption, value))
        .padding(10)
        .width(Length::Fill)
        .style(crate::view::list_outline)
        .into()
}

fn cell<'a>(content: String, width: Length, right: bool) -> Element<'a, Message> {
    let c = container(text(content).size(TEXT_SIZE).wrapping(Wrapping::None))
        .width(width)
        .clip(true);
    if right {
        c.align_right(width).into()
    } else {
        c.into()
    }
}

fn heading<'a>(content: &'a str, width: Length, right: bool) -> Element<'a, Message> {
    let c = container(text(content).size(SMALL_SIZE).style(text::secondary)).width(width);
    if right {
        c.align_right(width).into()
    } else {
        c.into()
    }
}

/// A titled, outlined table whose rows scroll.
fn table<'a>(
    title: &'a str,
    head: Element<'a, Message>,
    rows: Vec<Element<'a, Message>>,
    total: usize,
) -> Element<'a, Message> {
    let shown = rows.len();
    let mut content = column![text(title).size(TEXT_SIZE), head].spacing(6);
    content = content.push(scrollable(column(rows).spacing(4)).height(Length::Fill));
    if total > shown {
        content = content.push(
            text(strings::showing_first(shown, total))
                .size(SMALL_SIZE)
                .style(text::secondary),
        );
    }
    container(content)
        .padding(8)
        .width(Length::Fill)
        .height(Length::Fill)
        .style(crate::view::list_outline)
        .into()
}

fn topics_table(o: &OverviewStats, from_ms: i64) -> Element<'_, Message> {
    let mut topics: Vec<(&String, &TopicRow)> = o.topics.iter().collect();
    let rate = |r: &TopicRow| r.end.latest_rate().unwrap_or(0.0);
    topics.sort_by(|a, b| rate(b.1).total_cmp(&rate(a.1)).then(a.0.cmp(b.0)));
    let fixed = |w: f32| Length::Fixed(w);
    let head = row![
        heading(strings::COL_TOPIC, Length::Fill, false),
        heading(strings::COL_PARTITION, fixed(48.0), true),
        heading(strings::COL_RATE, fixed(NUMBER_W), true),
        heading(strings::COL_IN_WINDOW, fixed(NUMBER_W), true),
    ]
    .spacing(8)
    .into();
    let rows = topics
        .iter()
        .take(MAX_ROWS)
        .map(|(name, r)| {
            let in_window = r.end.growth_since(from_ms).map_or_else(
                || strings::NO_VALUE.to_string(),
                |(n, _)| format::thousands(n),
            );
            row![
                cell((*name).clone(), Length::Fill, false),
                cell(r.partitions.to_string(), fixed(48.0), true),
                cell(rate_text(r.end.latest_rate()), fixed(NUMBER_W), true),
                cell(in_window, fixed(NUMBER_W), true),
            ]
            .spacing(8)
            .into()
        })
        .collect();
    table(strings::TOPICS_BY_RATE, head, rows, topics.len())
}

fn groups_table(o: &OverviewStats, from_ms: i64) -> Element<'_, Message> {
    let mut groups: Vec<(&String, &GroupRow)> = o.groups.iter().collect();
    let lag = |r: &GroupRow| r.lag.last().unwrap_or(0);
    groups.sort_by(|a, b| lag(b.1).cmp(&lag(a.1)).then(a.0.cmp(b.0)));
    let fixed = |w: f32| Length::Fixed(w);
    let head = row![
        heading(strings::COL_GROUP, Length::Fill, false),
        heading(strings::COL_LAG, fixed(NUMBER_W), true),
        heading(strings::COL_RATE, fixed(NUMBER_W), true),
        heading(strings::COL_TREND, fixed(TREND_W), false),
    ]
    .spacing(8)
    .into();
    let rows = groups
        .iter()
        .take(MAX_ROWS)
        .map(|(name, r)| {
            let h = health(r.lag.change_since(from_ms), lag(r));
            row![
                cell((*name).clone(), Length::Fill, false),
                cell(
                    r.lag
                        .last()
                        .map_or_else(|| strings::NO_VALUE.to_string(), format::thousands),
                    fixed(NUMBER_W),
                    true
                ),
                cell(rate_text(r.consumed.latest_rate()), fixed(NUMBER_W), true),
                Element::from(
                    container(text(health_label(h)).size(TEXT_SIZE).style(health_style(h)))
                        .width(fixed(TREND_W))
                ),
            ]
            .spacing(8)
            .into()
        })
        .collect();
    table(strings::GROUPS_BY_LAG, head, rows, groups.len())
}
