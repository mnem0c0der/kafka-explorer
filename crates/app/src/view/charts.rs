//! The "Charts" tab of a topic and of a consumer group, and the parts the
//! cluster overview shares with it: the window switch, the figures above a
//! chart and the health label.

use chrono::Utc;
use iced::widget::{button, column, container, row, space, text, toggler};
use iced::{Alignment, Element, Length, Theme};

use super::chart::{self, LineChart, Series};
use crate::app::{App, Message};
use crate::state::metrics::{ChartWindow, Counter, Gauge, RatePoint};
use crate::state::monitor::{Data, GroupStats, Health, MAX_GAP_MS, Monitor, TopicStats, health};
use crate::{format, strings};

/// Lines of a chart: a label and its points, as `chart::Series` without colour.
pub type Lines = Vec<(String, Vec<(i64, Option<f64>)>)>;

const TEXT_SIZE: f32 = 13.0;
const SMALL_SIZE: f32 = 12.0;
/// Partitions drawn one by one; above this, the busiest ones and the rest
/// summed: with that line, one colour of `chart::palette` each.
const MAX_PARTITION_LINES: usize = 7;

/// A two-way switch button: primary when chosen.
pub fn segment<'a>(label: &'a str, chosen: bool, message: Message) -> Element<'a, Message> {
    button(text(label).size(TEXT_SIZE))
        .on_press(message)
        .style(if chosen {
            button::primary
        } else {
            button::secondary
        })
        .padding([2, 10])
        .into()
}

/// "5 min | 1 hour".
pub fn window_switch(window: ChartWindow) -> Element<'static, Message> {
    row![
        segment(
            strings::WINDOW_5_MIN,
            window == ChartWindow::FiveMinutes,
            Message::ChartWindow(ChartWindow::FiveMinutes)
        ),
        segment(
            strings::WINDOW_1_HOUR,
            window == ChartWindow::OneHour,
            Message::ChartWindow(ChartWindow::OneHour)
        ),
    ]
    .spacing(2)
    .into()
}

/// A figure with its caption above it.
pub fn figure<'a>(caption: &'a str, value: String) -> Element<'a, Message> {
    column![
        text(caption).size(SMALL_SIZE).style(text::secondary),
        text(value).size(20),
    ]
    .spacing(2)
    .into()
}

/// A rate, or "…" before there is one.
pub fn rate_text(rate: Option<f64>) -> String {
    rate.map_or_else(|| strings::NO_VALUE.to_string(), strings::rate)
}

pub fn health_label(h: Health) -> &'static str {
    match h {
        Health::Unknown => strings::HEALTH_UNKNOWN,
        Health::KeepingUp => strings::KEEPING_UP,
        Health::CatchingUp => strings::CATCHING_UP,
        Health::FallingBehind => strings::FALLING_BEHIND,
    }
}

pub fn health_style(h: Health) -> fn(&Theme) -> text::Style {
    match h {
        Health::Unknown => text::secondary,
        Health::KeepingUp | Health::CatchingUp => text::success,
        Health::FallingBehind => text::danger,
    }
}

/// The time span a chart shows: the window, ending now.
pub fn span(window: ChartWindow) -> (i64, i64) {
    let now = Utc::now().timestamp_millis();
    (now - window.ms(), now)
}

pub fn rate_points(c: &Counter, from_ms: i64) -> Vec<(i64, Option<f64>)> {
    c.rates(from_ms, MAX_GAP_MS)
        .into_iter()
        .map(|RatePoint { at_ms, rate }| (at_ms, rate))
        .collect()
}

pub fn gauge_points(g: &Gauge, from_ms: i64) -> Vec<(i64, Option<f64>)> {
    g.points(from_ms)
        .map(|(t, v)| (t, Some(v as f64)))
        .collect()
}

/// A chart titled `title`, with the series coloured from the theme.
pub fn titled_chart<'a>(
    title: &'a str,
    series: Lines,
    (from_ms, to_ms): (i64, i64),
    unit: &'static str,
    height: Length,
) -> Element<'a, Message> {
    let series = series
        .into_iter()
        .enumerate()
        .map(|(i, (label, points))| Series {
            label,
            color: i,
            points,
        })
        .collect::<Vec<_>>();
    let legend = row(series.iter().map(|s| {
        let index = s.color;
        row![
            text("●").size(SMALL_SIZE).style(move |theme: &Theme| {
                let colours = chart::palette(theme);
                text::Style {
                    color: Some(colours[index % colours.len()]),
                }
            }),
            text(s.label.clone()).size(SMALL_SIZE),
        ]
        .spacing(4)
        .into()
    }))
    .spacing(14);
    container(
        column![
            row![text(title).size(TEXT_SIZE), space::horizontal(), legend]
                .align_y(Alignment::Center),
            chart::view(
                LineChart {
                    series,
                    from_ms,
                    to_ms,
                    unit,
                },
                Length::Fill
            ),
        ]
        .spacing(4),
    )
    .padding(8)
    .height(height)
    .style(crate::view::list_outline)
    .into()
}

/// A muted line under the charts.
fn note(content: &str) -> Element<'_, Message> {
    text(content).size(SMALL_SIZE).style(text::secondary).into()
}

fn error_line(m: &Monitor) -> Option<Element<'_, Message>> {
    m.error
        .as_deref()
        .map(|e| text(e).size(SMALL_SIZE).style(text::danger).into())
}

/// The charts tab of the open topic or group, or nothing to show yet.
pub fn view(app: &App) -> Element<'_, Message> {
    let Some(m) = &app.monitor else {
        return container(text(strings::LOADING).style(text::secondary))
            .center(Length::Fill)
            .into();
    };
    match &m.data {
        Data::Topic(t) => topic(m, t),
        Data::Group(g) => group(m, g),
        Data::Overview(_) => space().into(),
    }
}

fn topic<'a>(m: &'a Monitor, t: &'a TopicStats) -> Element<'a, Message> {
    let window = span(m.window);
    let in_window = t
        .total
        .growth_since(window.0)
        .map(|(n, ms)| (n, n as f64 * 1000.0 / ms.max(1) as f64));
    let figures = row![
        figure(strings::INCOMING, rate_text(t.total.latest_rate())),
        figure(
            strings::COL_IN_WINDOW,
            in_window.map_or_else(
                || strings::NO_VALUE.to_string(),
                |(n, _)| format::thousands(n)
            )
        ),
        figure(strings::AVERAGE, rate_text(in_window.map(|(_, avg)| avg))),
        space::horizontal(),
        toggler(t.by_partition)
            .label(strings::BY_PARTITION)
            .on_toggle(Message::ChartByPartition)
            .text_size(TEXT_SIZE),
        window_switch(m.window),
    ]
    .spacing(24)
    .align_y(Alignment::Center);

    let series = if t.by_partition {
        partition_series(t, window.0)
    } else {
        vec![(
            strings::INCOMING.to_string(),
            rate_points(&t.total, window.0),
        )]
    };
    let mut body = column![figures].spacing(10).height(Length::Fill);
    if m.loading_history {
        body = body.push(note(strings::LOADING_HISTORY));
    } else if t.total.len() < 2 {
        body = body.push(note(strings::MEASURING));
    }
    body = body.push(titled_chart(
        strings::CHART_INCOMING,
        series,
        window,
        strings::RATE_UNIT,
        Length::Fill,
    ));
    if let Some(e) = error_line(m) {
        body = body.push(e);
    }
    body.push(note(strings::TOPIC_CHARTS_NOTE)).into()
}

/// One line per partition, the busiest first; beyond `MAX_PARTITION_LINES`
/// the rest are summed into one line.
fn partition_series(t: &TopicStats, from_ms: i64) -> Lines {
    let mut parts: Vec<(&i32, &Counter)> = t.partitions.iter().collect();
    let growth = |c: &Counter| c.growth_since(from_ms).map_or(0, |(n, _)| n);
    parts.sort_by_key(|(p, c)| (std::cmp::Reverse(growth(c)), **p));
    let mut series: Vec<_> = parts
        .iter()
        .take(MAX_PARTITION_LINES)
        .map(|(p, c)| (strings::partition_series(**p), rate_points(c, from_ms)))
        .collect();
    let rest: Vec<&Counter> = parts
        .iter()
        .skip(MAX_PARTITION_LINES)
        .map(|(_, c)| *c)
        .collect();
    if !rest.is_empty() {
        // The rest summed point by point: their samples share timestamps.
        let mut summed: std::collections::BTreeMap<i64, Option<f64>> = Default::default();
        for c in rest {
            for (t, v) in rate_points(c, from_ms) {
                let slot = summed.entry(t).or_insert(Some(0.0));
                *slot = match (*slot, v) {
                    (Some(a), Some(b)) => Some(a + b),
                    _ => None,
                };
            }
        }
        series.push((
            strings::OTHER_PARTITIONS.to_string(),
            summed.into_iter().collect(),
        ));
    }
    series
}

fn group<'a>(m: &'a Monitor, g: &'a GroupStats) -> Element<'a, Message> {
    let window = span(m.window);
    let lag = g.lag.last();
    let state = health(g.lag.change_since(window.0), lag.unwrap_or(0));
    let figures = row![
        figure(strings::CONSUMED, rate_text(g.consumed.latest_rate())),
        figure(strings::INCOMING, rate_text(g.incoming.latest_rate())),
        figure(
            strings::COL_LAG,
            lag.map_or_else(|| strings::NO_VALUE.to_string(), format::thousands)
        ),
        column![
            text(strings::COL_TREND)
                .size(SMALL_SIZE)
                .style(text::secondary),
            text(health_label(state))
                .size(20)
                .style(health_style(state)),
        ]
        .spacing(2),
        space::horizontal(),
        window_switch(m.window),
    ]
    .spacing(24)
    .align_y(Alignment::Center);

    let mut body = column![figures].spacing(10).height(Length::Fill);
    if g.consumed.len() < 2 {
        body = body.push(note(strings::MEASURING));
    }
    body = body
        .push(titled_chart(
            strings::CHART_GROUP_RATES,
            vec![
                (
                    strings::CONSUMED.to_string(),
                    rate_points(&g.consumed, window.0),
                ),
                (
                    strings::INCOMING.to_string(),
                    rate_points(&g.incoming, window.0),
                ),
            ],
            window,
            strings::RATE_UNIT,
            Length::FillPortion(3),
        ))
        .push(titled_chart(
            strings::CHART_LAG,
            vec![(strings::COL_LAG.to_string(), gauge_points(&g.lag, window.0))],
            window,
            "",
            Length::FillPortion(2),
        ));
    if let Some(e) = error_line(m) {
        body = body.push(e);
    }
    body.push(note(strings::GROUP_CHARTS_NOTE)).into()
}
