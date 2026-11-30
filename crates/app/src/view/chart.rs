//! A line chart over time drawn on a canvas: a value axis with gridlines, a
//! time axis, one line per series (a `None` value breaks the line) and, under
//! the cursor, a marker with every series' value at that time.

use chrono::{Local, TimeZone};
use iced::alignment::Vertical;
use iced::mouse;
use iced::widget::canvas::{self, Action, Frame, Geometry, Path, Stroke, Text};
use iced::{Alignment, Color, Element, Event, Font, Length, Pixels, Point, Rectangle, Size, Theme};

use crate::app::Message;

/// Room for the value labels left of the plot.
const LEFT: f32 = 52.0;
/// Room for the time labels under the plot.
const BOTTOM: f32 = 22.0;
const TOP: f32 = 10.0;
const RIGHT: f32 = 12.0;
const LABEL_SIZE: f32 = 11.0;
/// Most horizontal gridlines above the zero line.
const MAX_GRID_LINES: f64 = 5.0;

/// One line of a chart: a value per time (Unix ms); `None` breaks the line.
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub label: String,
    /// Index into `palette`; the colour comes from the theme when drawn.
    pub color: usize,
    pub points: Vec<(i64, Option<f64>)>,
}

/// What a chart shows: its series over `[from_ms, to_ms]`. The first series
/// is also filled under its line.
#[derive(Debug, Clone, PartialEq)]
pub struct LineChart {
    pub series: Vec<Series>,
    pub from_ms: i64,
    pub to_ms: i64,
    /// Appended to values in the hover box, e.g. "msg/s".
    pub unit: &'static str,
}

pub fn view<'a>(chart: LineChart, height: Length) -> Element<'a, Message> {
    canvas::Canvas::new(chart)
        .width(Length::Fill)
        .height(height)
        .into()
}

/// The colours of the lines, in order; later series reuse them.
pub fn palette(theme: &Theme) -> [Color; 8] {
    let p = theme.extended_palette();
    [
        p.primary.base.color,
        p.success.base.color,
        p.danger.base.color,
        Color::from_rgb8(0xE0, 0x9F, 0x1F),
        Color::from_rgb8(0x8E, 0x5C, 0xD9),
        Color::from_rgb8(0x1F, 0xA8, 0xB8),
        Color::from_rgb8(0xD9, 0x5C, 0xA8),
        Color::from_rgb8(0x7A, 0x8B, 0x99),
    ]
}

/// The smallest of 1, 2, 2.5, 5 times a power of ten that is at least `v`;
/// 1 for nothing to show.
pub fn nice_ceiling(v: f64) -> f64 {
    if !v.is_finite() || v <= 0.0 {
        return 1.0;
    }
    let base = 10f64.powf(v.log10().floor());
    [1.0, 2.0, 2.5, 5.0, 10.0]
        .iter()
        .map(|m| m * base)
        .find(|&c| c >= v * (1.0 - 1e-9))
        .unwrap_or(10.0 * base)
}

/// The value axis for values up to `max`: a round step (1, 2, 2.5 or 5
/// times a power of ten) giving at most `MAX_GRID_LINES` lines, and the top
/// of the axis, a whole number of steps.
pub fn axis(max: f64) -> (f64, f64) {
    let step = nice_ceiling(max / MAX_GRID_LINES);
    let top = ((max / step).ceil() * step).max(step);
    (top, step)
}

/// A value in a few characters: 950, 1.2k, 3.4M; fractions below 10 keep
/// one decimal.
pub fn compact(v: f64) -> String {
    let a = v.abs();
    let (scaled, suffix) = if a >= 1e9 {
        (v / 1e9, "G")
    } else if a >= 1e6 {
        (v / 1e6, "M")
    } else if a >= 1e3 {
        (v / 1e3, "k")
    } else {
        (v, "")
    };
    let digits = if scaled.abs() < 10.0 && (scaled.fract().abs() > 0.05 || !suffix.is_empty()) {
        1
    } else {
        0
    };
    let text = format!("{scaled:.digits$}");
    let text = text.strip_suffix(".0").map(str::to_string).unwrap_or(text);
    format!("{text}{suffix}")
}

/// The time-axis ticks for a span: every minute up to 10 minutes, then every
/// 5, 10 or 15 minutes, aligned to whole minutes.
pub fn time_ticks(from_ms: i64, to_ms: i64) -> Vec<i64> {
    let span_min = (to_ms - from_ms) / 60_000;
    let step = match span_min {
        ..=10 => 60_000,
        11..=30 => 5 * 60_000,
        31..=60 => 10 * 60_000,
        _ => 15 * 60_000,
    };
    let first = from_ms.div_euclid(step) * step + step;
    (0..)
        .map(|i| first + i * step)
        .take_while(|&t| t <= to_ms)
        .collect()
}

fn clock(ms: i64, seconds: bool) -> String {
    match Local.timestamp_millis_opt(ms).single() {
        Some(t) if seconds => t.format("%H:%M:%S").to_string(),
        Some(t) => t.format("%H:%M").to_string(),
        None => String::new(),
    }
}

impl LineChart {
    fn max_value(&self) -> f64 {
        self.series
            .iter()
            .flat_map(|s| s.points.iter())
            .filter(|(t, _)| *t >= self.from_ms && *t <= self.to_ms)
            .filter_map(|(_, v)| *v)
            .fold(0.0, f64::max)
    }

    /// For each series, its point nearest to `at_ms` within the window.
    fn values_at(&self, at_ms: i64) -> Vec<(&Series, Option<(i64, f64)>)> {
        self.series
            .iter()
            .map(|s| {
                let nearest = s
                    .points
                    .iter()
                    .filter(|(t, _)| *t >= self.from_ms && *t <= self.to_ms)
                    .min_by_key(|(t, _)| (t - at_ms).abs())
                    .and_then(|&(t, v)| v.map(|v| (t, v)));
                (s, nearest)
            })
            .collect()
    }
}

/// The plot area inside the canvas and the conversions to it.
struct Plot {
    area: Rectangle,
    from_ms: i64,
    to_ms: i64,
    top: f64,
}

impl Plot {
    fn x(&self, ms: i64) -> f32 {
        let span = (self.to_ms - self.from_ms).max(1) as f32;
        self.area.x + (ms - self.from_ms) as f32 / span * self.area.width
    }

    fn y(&self, v: f64) -> f32 {
        let share = (v / self.top).clamp(0.0, 1.0) as f32;
        self.area.y + self.area.height * (1.0 - share)
    }

    fn time_at(&self, x: f32) -> i64 {
        let share = ((x - self.area.x) / self.area.width).clamp(0.0, 1.0);
        self.from_ms + (share * (self.to_ms - self.from_ms) as f32) as i64
    }
}

fn label(content: String, position: Point, color: Color, align_x: Alignment) -> Text {
    Text {
        content,
        position,
        color,
        size: Pixels(LABEL_SIZE),
        font: Font::default(),
        align_x: align_x.into(),
        align_y: Vertical::Center,
        ..Text::default()
    }
}

impl canvas::Program<Message> for LineChart {
    /// The cursor's position over the chart, for the hover marker.
    type State = Option<Point>;

    fn update(
        &self,
        state: &mut Self::State,
        event: &Event,
        bounds: Rectangle,
        cursor: mouse::Cursor,
    ) -> Option<Action<Message>> {
        if !matches!(event, Event::Mouse(_)) {
            return None;
        }
        let now = cursor.position_in(bounds);
        (now != *state).then(|| {
            *state = now;
            Action::request_redraw()
        })
    }

    fn draw(
        &self,
        state: &Self::State,
        renderer: &iced::Renderer,
        theme: &Theme,
        bounds: Rectangle,
        _cursor: mouse::Cursor,
    ) -> Vec<Geometry> {
        let mut frame = Frame::new(renderer, bounds.size());
        let colours = self::palette(theme);
        let colour = |i: usize| colours[i % colours.len()];
        let palette = theme.extended_palette();
        let text_color = palette.background.base.text.scale_alpha(0.6);
        let grid_color = palette.background.strong.color.scale_alpha(0.5);
        let plot = Plot {
            area: Rectangle {
                x: LEFT,
                y: TOP,
                width: (bounds.width - LEFT - RIGHT).max(1.0),
                height: (bounds.height - TOP - BOTTOM).max(1.0),
            },
            from_ms: self.from_ms,
            to_ms: self.to_ms,
            top: 0.0,
        };
        let (top, step) = axis(self.max_value());
        let plot = Plot { top, ..plot };
        let area = plot.area;

        // Value gridlines and labels.
        let lines = (top / step).round() as usize;
        for i in 0..=lines {
            let v = step * i as f64;
            let y = plot.y(v);
            let line = Path::line(Point::new(area.x, y), Point::new(area.x + area.width, y));
            frame.stroke(
                &line,
                Stroke::default().with_color(grid_color).with_width(1.0),
            );
            frame.fill_text(label(
                compact(v),
                Point::new(area.x - 8.0, y),
                text_color,
                Alignment::End,
            ));
        }
        // Time labels.
        for t in time_ticks(self.from_ms, self.to_ms) {
            let x = plot.x(t);
            if x < area.x + 16.0 || x > area.x + area.width - 16.0 {
                continue;
            }
            frame.fill_text(label(
                clock(t, false),
                Point::new(x, area.y + area.height + BOTTOM / 2.0 + 2.0),
                text_color,
                Alignment::Center,
            ));
        }

        // Lines, broken at gaps; the first one also filled under it.
        for (index, series) in self.series.iter().enumerate() {
            let visible: Vec<(i64, Option<f64>)> = series
                .points
                .iter()
                .copied()
                .filter(|(t, _)| *t >= self.from_ms && *t <= self.to_ms)
                .collect();
            let runs: Vec<Vec<Point>> = visible
                .split(|(_, v)| v.is_none())
                .filter(|run| !run.is_empty())
                .map(|run| {
                    run.iter()
                        .map(|&(t, v)| Point::new(plot.x(t), plot.y(v.unwrap_or(0.0))))
                        .collect()
                })
                .collect();
            for run in &runs {
                if index == 0 && run.len() > 1 {
                    let base = area.y + area.height;
                    let fill = Path::new(|b| {
                        b.move_to(Point::new(run[0].x, base));
                        for p in run {
                            b.line_to(*p);
                        }
                        b.line_to(Point::new(run[run.len() - 1].x, base));
                        b.close();
                    });
                    frame.fill(&fill, colour(series.color).scale_alpha(0.12));
                }
                if run.len() == 1 {
                    frame.fill(&Path::circle(run[0], 2.0), colour(series.color));
                    continue;
                }
                let line = Path::new(|b| {
                    b.move_to(run[0]);
                    for p in &run[1..] {
                        b.line_to(*p);
                    }
                });
                frame.stroke(
                    &line,
                    Stroke::default()
                        .with_color(colour(series.color))
                        .with_width(2.0),
                );
            }
        }

        // The hover marker and the values at that time.
        if let Some(cursor) = state.filter(|p| area.contains(*p)) {
            let at = plot.time_at(cursor.x);
            let values = self.values_at(at);
            if let Some(t) = values.iter().filter_map(|(_, v)| v.map(|(t, _)| t)).next() {
                let x = plot.x(t);
                let marker = Path::line(Point::new(x, area.y), Point::new(x, area.y + area.height));
                frame.stroke(
                    &marker,
                    Stroke::default().with_color(text_color).with_width(1.0),
                );
                let mut lines = vec![(clock(t, true), text_color)];
                for (series, value) in &values {
                    if let Some((_, v)) = value {
                        frame.fill(
                            &Path::circle(Point::new(x, plot.y(*v)), 3.5),
                            colour(series.color),
                        );
                        let unit = if self.unit.is_empty() {
                            String::new()
                        } else {
                            format!(" {}", self.unit)
                        };
                        lines.push((
                            format!("{}: {}{unit}", series.label, compact(*v)),
                            colour(series.color),
                        ));
                    }
                }
                let line_h = 16.0;
                let width = lines
                    .iter()
                    .map(|(s, _)| s.chars().count() as f32 * 6.4)
                    .fold(0.0, f32::max)
                    + 16.0;
                let height = lines.len() as f32 * line_h + 8.0;
                // Right of the marker, or left of it near the right edge.
                let left = if x + 12.0 + width > area.x + area.width {
                    x - 12.0 - width
                } else {
                    x + 12.0
                };
                let top = area.y + 4.0;
                let panel = Path::rectangle(Point::new(left, top), Size::new(width, height));
                frame.fill(&panel, palette.background.base.color.scale_alpha(0.94));
                frame.stroke(
                    &panel,
                    Stroke::default()
                        .with_color(palette.background.strong.color)
                        .with_width(1.0),
                );
                for (i, (content, color)) in lines.into_iter().enumerate() {
                    frame.fill_text(label(
                        content,
                        Point::new(left + 8.0, top + 4.0 + line_h * (i as f32 + 0.5)),
                        if i == 0 { text_color } else { color },
                        Alignment::Start,
                    ));
                }
            }
        }
        vec![frame.into_geometry()]
    }

    fn mouse_interaction(
        &self,
        _state: &Self::State,
        bounds: Rectangle,
        cursor: mouse::Cursor,
    ) -> mouse::Interaction {
        if cursor.is_over(bounds) {
            mouse::Interaction::Crosshair
        } else {
            mouse::Interaction::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ceilings_are_round_numbers() {
        assert_eq!(nice_ceiling(0.0), 1.0);
        assert_eq!(nice_ceiling(f64::NAN), 1.0);
        assert_eq!(nice_ceiling(0.7), 1.0);
        assert_eq!(nice_ceiling(1.0), 1.0);
        assert_eq!(nice_ceiling(1.3), 2.0);
        assert_eq!(nice_ceiling(2.2), 2.5);
        assert_eq!(nice_ceiling(42.0), 50.0);
        assert_eq!(nice_ceiling(51.0), 100.0);
        assert_eq!(nice_ceiling(1_234.0), 2_000.0);
    }

    #[test]
    fn axes_have_round_steps() {
        assert_eq!(axis(0.0), (1.0, 1.0));
        assert_eq!(axis(3_340.0), (4_000.0, 1_000.0));
        assert_eq!(axis(52.0), (60.0, 20.0));
        assert_eq!(axis(100.0), (100.0, 20.0));
        assert_eq!(axis(9.0), (10.0, 2.0));
        let (top, step) = axis(123_456.0);
        assert!(top >= 123_456.0 && top / step <= 5.0);
    }

    #[test]
    fn values_are_compact() {
        assert_eq!(compact(0.0), "0");
        assert_eq!(compact(0.5), "0.5");
        assert_eq!(compact(7.26), "7.3");
        assert_eq!(compact(42.0), "42");
        assert_eq!(compact(950.0), "950");
        assert_eq!(compact(1_000.0), "1k");
        assert_eq!(compact(1_260.0), "1.3k");
        assert_eq!(compact(12_600.0), "13k");
        assert_eq!(compact(3_400_000.0), "3.4M");
        assert_eq!(compact(2e9), "2G");
    }

    #[test]
    fn ticks_follow_the_span() {
        let from = 10 * 60_000 + 30_000;
        let five = time_ticks(from, from + 5 * 60_000);
        assert_eq!(five.len(), 5);
        assert!(five.iter().all(|t| t % 60_000 == 0));
        let hour = time_ticks(from, from + 60 * 60_000);
        assert_eq!(hour.len(), 6);
        assert!(hour.iter().all(|t| t % (10 * 60_000) == 0));
    }

    #[test]
    fn hover_finds_the_nearest_point_of_each_series() {
        let chart = LineChart {
            series: vec![
                Series {
                    label: "in".into(),
                    color: 0,
                    points: vec![(1_000, Some(1.0)), (2_000, Some(2.0)), (3_000, None)],
                },
                Series {
                    label: "out".into(),
                    color: 1,
                    points: vec![],
                },
            ],
            from_ms: 0,
            to_ms: 4_000,
            unit: "msg/s",
        };
        let v = chart.values_at(1_900);
        assert_eq!(v[0].1, Some((2_000, 2.0)));
        assert_eq!(v[1].1, None);
        assert_eq!(chart.values_at(3_100)[0].1, None, "a gap has no value");
        assert_eq!(chart.max_value(), 2.0);
    }
}
