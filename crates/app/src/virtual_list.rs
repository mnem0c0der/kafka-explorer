//! Row-window calculation for virtualised lists.

use std::ops::Range;

pub const ROW_HEIGHT: f32 = 24.0;
/// Extra rows rendered above and below the viewport.
const OVERSCAN: usize = 5;

/// Rows to render for a list scrolled by `scroll_y` in a viewport `viewport_h` tall.
/// Non-finite or negative scroll counts as 0; non-finite or non-positive height as one row.
pub fn visible_range(scroll_y: f32, viewport_h: f32, total: usize) -> Range<usize> {
    let scroll = if scroll_y.is_finite() && scroll_y > 0.0 {
        scroll_y
    } else if scroll_y == f32::INFINITY {
        f32::MAX
    } else {
        0.0
    };
    let height = if viewport_h.is_finite() && viewport_h > 0.0 {
        viewport_h
    } else {
        ROW_HEIGHT
    };
    let first = ((scroll / ROW_HEIGHT).floor() as usize).min(total);
    let rows = (height / ROW_HEIGHT).ceil() as usize;
    let start = first.saturating_sub(OVERSCAN);
    let end = first
        .saturating_add(rows)
        .saturating_add(OVERSCAN)
        .min(total);
    start..end
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn visible_range_bounds() {
        assert_eq!(visible_range(0.0, 240.0, 1000), 0..15);
        assert_eq!(visible_range(2400.0, 240.0, 1000), 95..115);
        assert_eq!(visible_range(1e9, 240.0, 1000), 995..1000);
        assert_eq!(visible_range(0.0, 240.0, 3), 0..3);
        assert_eq!(visible_range(0.0, 240.0, 0), 0..0);
    }
    #[test]
    fn visible_range_degenerate_inputs() {
        assert_eq!(visible_range(f32::NAN, f32::NAN, 100), 0..6);
        assert_eq!(visible_range(-50.0, f32::INFINITY, 100), 0..6);
        assert_eq!(visible_range(f32::NEG_INFINITY, -1.0, 100), 0..6);
        assert_eq!(visible_range(f32::INFINITY, 240.0, 100), 95..100);
        assert_eq!(visible_range(0.0, 240.0, usize::MAX).end, 15);
    }
}
