//! Time series behind the charts. Kafka keeps no rates: they are derived from
//! offsets sampled while a chart is open. A counter is a sum of offsets (end
//! offsets for messages in, committed offsets for messages consumed); its
//! rate between two samples is the difference over the time between them.

use std::collections::VecDeque;

/// How far back samples are kept: the longest chart window.
pub const HISTORY_MS: i64 = 60 * 60 * 1000;
/// Upper bound on the samples of one series, whatever the sampling interval.
const MAX_SAMPLES: usize = 1_000;

/// The time span a chart shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChartWindow {
    #[default]
    FiveMinutes,
    OneHour,
}

impl ChartWindow {
    pub fn ms(self) -> i64 {
        match self {
            ChartWindow::FiveMinutes => 5 * 60 * 1000,
            ChartWindow::OneHour => HISTORY_MS,
        }
    }
}

/// Drops samples older than `HISTORY_MS` before `now_ms`, and the oldest
/// beyond `MAX_SAMPLES`.
fn trim(samples: &mut VecDeque<(i64, i64)>, now_ms: i64) {
    while samples
        .front()
        .is_some_and(|&(t, _)| t < now_ms - HISTORY_MS)
    {
        samples.pop_front();
    }
    while samples.len() > MAX_SAMPLES {
        samples.pop_front();
    }
}

/// Samples (Unix ms, value) of a counter that only grows: a sum of offsets.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Counter {
    samples: VecDeque<(i64, i64)>,
}

impl Counter {
    /// Adds a sample. One not later than the last is ignored. A value below
    /// the last one means the offsets went back (a topic deleted and created
    /// again, a group reset): the history before it no longer compares, so it
    /// is dropped.
    pub fn push(&mut self, at_ms: i64, value: i64) {
        if let Some(&(t, v)) = self.samples.back() {
            if at_ms <= t {
                return;
            }
            if value < v {
                self.samples.clear();
            }
        }
        self.samples.push_back((at_ms, value));
        trim(&mut self.samples, at_ms);
    }

    #[cfg(test)]
    pub fn last(&self) -> Option<(i64, i64)> {
        self.samples.back().copied()
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    /// Rate per second between consecutive samples, at the later sample's
    /// time, for pairs ending after `since_ms`. Pairs further apart than
    /// `max_gap_ms` (polling was paused) give no point, so the line breaks
    /// there instead of averaging over the pause.
    pub fn rates(&self, since_ms: i64, max_gap_ms: i64) -> Vec<RatePoint> {
        self.samples
            .iter()
            .zip(self.samples.iter().skip(1))
            .filter(|(_, (t1, _))| *t1 > since_ms)
            .map(|(&(t0, v0), &(t1, v1))| {
                let rate = if t1 - t0 > max_gap_ms {
                    None
                } else {
                    Some((v1 - v0) as f64 * 1000.0 / (t1 - t0) as f64)
                };
                RatePoint { at_ms: t1, rate }
            })
            .collect()
    }

    /// The rate between the last two samples.
    pub fn latest_rate(&self) -> Option<f64> {
        let n = self.samples.len();
        if n < 2 {
            return None;
        }
        let (t0, v0) = self.samples[n - 2];
        let (t1, v1) = self.samples[n - 1];
        Some((v1 - v0) as f64 * 1000.0 / (t1 - t0) as f64)
    }

    /// How much the counter grew from the first sample at or after `since_ms`
    /// to the last one, and over how many milliseconds.
    pub fn growth_since(&self, since_ms: i64) -> Option<(i64, i64)> {
        let first = self.samples.iter().find(|&&(t, _)| t >= since_ms)?;
        let last = self.samples.back()?;
        (last.0 > first.0).then_some((last.1 - first.1, last.0 - first.0))
    }
}

/// One point of a rate line; `None` breaks the line.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RatePoint {
    pub at_ms: i64,
    pub rate: Option<f64>,
}

/// Samples (Unix ms, value) of a quantity that goes up and down: a lag.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Gauge {
    samples: VecDeque<(i64, i64)>,
}

impl Gauge {
    /// Adds a sample; one not later than the last is ignored.
    pub fn push(&mut self, at_ms: i64, value: i64) {
        if self.samples.back().is_some_and(|&(t, _)| at_ms <= t) {
            return;
        }
        self.samples.push_back((at_ms, value));
        trim(&mut self.samples, at_ms);
    }

    pub fn last(&self) -> Option<i64> {
        self.samples.back().map(|&(_, v)| v)
    }

    /// The samples after `since_ms`.
    pub fn points(&self, since_ms: i64) -> impl Iterator<Item = (i64, i64)> + '_ {
        self.samples
            .iter()
            .copied()
            .filter(move |&(t, _)| t > since_ms)
    }

    /// Change from the sample at or after `since_ms` to the last: positive
    /// when the lag grows.
    pub fn change_since(&self, since_ms: i64) -> Option<i64> {
        let first = self.samples.iter().find(|&&(t, _)| t >= since_ms)?;
        let last = self.samples.back()?;
        (last.0 > first.0).then_some(last.1 - first.1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GAP: i64 = 30_000;

    #[test]
    fn rate_is_the_growth_per_second_between_samples() {
        let mut c = Counter::default();
        c.push(1_000, 100);
        c.push(6_000, 150);
        c.push(11_000, 150);
        assert_eq!(
            c.rates(0, GAP),
            vec![
                RatePoint {
                    at_ms: 6_000,
                    rate: Some(10.0)
                },
                RatePoint {
                    at_ms: 11_000,
                    rate: Some(0.0)
                },
            ]
        );
        assert_eq!(c.latest_rate(), Some(0.0));
        assert_eq!(c.growth_since(0), Some((50, 10_000)));
    }

    #[test]
    fn one_sample_has_no_rate() {
        let mut c = Counter::default();
        assert_eq!(c.latest_rate(), None);
        c.push(1_000, 5);
        assert_eq!(c.latest_rate(), None);
        assert!(c.rates(0, GAP).is_empty());
        assert_eq!(c.growth_since(0), None);
    }

    #[test]
    fn samples_out_of_order_are_ignored() {
        let mut c = Counter::default();
        c.push(5_000, 10);
        c.push(5_000, 20);
        c.push(4_000, 30);
        assert_eq!(c.len(), 1);
        assert_eq!(c.last(), Some((5_000, 10)));
    }

    #[test]
    fn offsets_going_back_restart_the_history() {
        let mut c = Counter::default();
        c.push(1_000, 500);
        c.push(2_000, 600);
        c.push(3_000, 10);
        assert_eq!(c.len(), 1);
        assert_eq!(c.latest_rate(), None, "no negative rate");
        c.push(4_000, 30);
        assert_eq!(c.latest_rate(), Some(20.0));
    }

    #[test]
    fn a_pause_breaks_the_line() {
        let mut c = Counter::default();
        c.push(0, 0);
        c.push(5_000, 50);
        c.push(65_000, 650);
        c.push(70_000, 700);
        let rates: Vec<_> = c.rates(0, GAP).iter().map(|p| p.rate).collect();
        assert_eq!(rates, vec![Some(10.0), None, Some(10.0)]);
    }

    #[test]
    fn only_points_in_the_window_are_returned() {
        let mut c = Counter::default();
        for i in 0..10 {
            c.push(i * 1_000, i * 10);
        }
        let points = c.rates(7_000, GAP);
        assert_eq!(
            points.iter().map(|p| p.at_ms).collect::<Vec<_>>(),
            vec![8_000, 9_000]
        );
        assert_eq!(c.growth_since(5_000), Some((40, 4_000)));
    }

    #[test]
    fn history_older_than_an_hour_is_dropped() {
        let mut c = Counter::default();
        c.push(0, 0);
        c.push(HISTORY_MS / 2, 10);
        c.push(HISTORY_MS + 1, 20);
        assert_eq!(c.len(), 2);
        let mut g = Gauge::default();
        g.push(0, 3);
        g.push(HISTORY_MS + 1, 4);
        assert_eq!(g.points(-1).count(), 1);
    }

    #[test]
    fn a_series_never_grows_past_its_cap() {
        let mut c = Counter::default();
        for i in 0..(MAX_SAMPLES as i64 + 50) {
            c.push(i, i);
        }
        assert_eq!(c.len(), MAX_SAMPLES);
    }

    #[test]
    fn gauge_reports_its_change() {
        let mut g = Gauge::default();
        g.push(1_000, 40);
        g.push(2_000, 25);
        g.push(3_000, 30);
        assert_eq!(g.last(), Some(30));
        assert_eq!(g.change_since(0), Some(-10));
        assert_eq!(g.change_since(2_000), Some(5));
        assert_eq!(
            g.points(1_500).collect::<Vec<_>>(),
            vec![(2_000, 25), (3_000, 30)]
        );
    }

    #[test]
    fn windows_have_their_length() {
        assert_eq!(ChartWindow::FiveMinutes.ms(), 300_000);
        assert_eq!(ChartWindow::OneHour.ms(), HISTORY_MS);
    }
}
