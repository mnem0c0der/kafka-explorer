//! The detail view's state: the field tree of a JSON value, the text pages
//! of every tab, and their handlers. Both are derived from the selected
//! record without background work, so they need no run ids: they are rebuilt
//! whenever the selection changes (a click, an eviction, a new read, another
//! decoder) and go with the reading panel when it closes.

use iced::Task;
use iced::widget::text_editor;
use kafka_explorer_core::{Decoded, Record};

use super::pager::{self, Page, PageSource};
use super::reading::{DETAIL_MAX_BYTES, DetailTab, Reading};
use super::tree::{NodeId, Tree};
use crate::app::{App, Message};
use crate::format;

/// The tree's scrollable, snapped to the top when another record is shown.
pub const TREE_ID: &str = "detail-tree";

/// How a JSON-shaped value is shown: as a tree of fields or as text.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DetailMode {
    Tree,
    Text,
}

/// What the pages of `tab` are cut from.
fn source(record: &Record, tab: DetailTab) -> PageSource<'_> {
    match tab {
        DetailTab::Value => PageSource::Value(&record.value),
        DetailTab::Key => PageSource::Key(record.key.as_deref()),
        DetailTab::Headers => PageSource::Headers(&record.headers),
    }
}

impl Reading {
    /// The view shown: the tree only on the value tab of a JSON-shaped value
    /// and when it is chosen, the text otherwise.
    pub fn detail_mode(&self) -> DetailMode {
        if self.tab == DetailTab::Value && self.tree.is_some() {
            self.mode
        } else {
            DetailMode::Text
        }
    }

    /// The whole text of the selected record's current tab, uncut (for
    /// "Copy all"); built only when asked for.
    pub fn full_detail_text(&self) -> Option<String> {
        let r = self.selected_record()?;
        Some(match self.tab {
            DetailTab::Value => format::detail_text(&r.value),
            DetailTab::Key => format::key_text_capped(r.key.as_deref(), usize::MAX).0,
            DetailTab::Headers => pager::headers_text(&r.headers),
        })
    }

    /// After the selection changed (chosen, dropped or evicted): a fresh tree
    /// for a JSON-shaped value, the first page of the text.
    pub(crate) fn selection_changed(&mut self) {
        self.tree = match self.selected_record().map(|r| &r.value) {
            Some(Decoded::Json(v)) => Some(Tree::new(v)),
            _ => None,
        };
        self.tree_scroll_y = 0.0;
        self.page_index = 0;
        self.refresh_page();
    }

    /// The text page of `index` for the selection and tab; empty while the
    /// tree is shown.
    fn page_at(&self, index: usize) -> Page {
        match self.selected_record() {
            Some(r) if self.detail_mode() == DetailMode::Text => {
                pager::page(&source(r, self.tab), index, DETAIL_MAX_BYTES)
            }
            _ => Page {
                text: String::new(),
                has_more: false,
            },
        }
    }

    /// Rebuilds the editor's text from page `page_index`.
    fn refresh_page(&mut self) {
        let page = self.page_at(self.page_index);
        self.show_page(page);
    }

    fn show_page(&mut self, page: Page) {
        self.detail = text_editor::Content::with_text(&page.text);
        self.page_has_more = page.has_more;
    }

    /// Runs `f` on the tree with the selected record's value.
    fn with_tree(&mut self, f: impl FnOnce(&mut Tree, &serde_json::Value)) {
        let Some((p, o)) = self.selected else {
            return;
        };
        if let (Some(record), Some(tree)) = (self.window.find(p, o), self.tree.as_mut())
            && let Decoded::Json(v) = &record.value
        {
            f(tree, v);
        }
    }
}

/// Scrolls the tree back to its first row (its offset lives in the widget).
pub(crate) fn snap_tree_to_top() -> Task<Message> {
    iced::widget::operation::snap_to(TREE_ID, iced::widget::operation::RelativeOffset::START)
}

impl App {
    /// Shows a record of the window; choosing the shown one again keeps its
    /// tree as it is.
    pub(crate) fn select_record(&mut self, partition: i32, offset: i64) -> Task<Message> {
        if let Some(r) = &mut self.reading
            && r.selected != Some((partition, offset))
            && r.window.find(partition, offset).is_some()
        {
            r.selected = Some((partition, offset));
            r.selection_changed();
            return snap_tree_to_top();
        }
        Task::none()
    }

    /// Another tab: its first page; the tree is kept for the value tab.
    pub(crate) fn detail_tab(&mut self, tab: DetailTab) -> Task<Message> {
        if let Some(r) = &mut self.reading {
            r.tab = tab;
            r.page_index = 0;
            r.tree_scroll_y = 0.0;
            r.refresh_page();
        }
        snap_tree_to_top()
    }

    /// Tree or text for JSON values, remembered while the app runs.
    pub(crate) fn detail_mode(&mut self, mode: DetailMode) -> Task<Message> {
        self.detail_mode = mode;
        if let Some(r) = &mut self.reading {
            r.mode = mode;
            r.page_index = 0;
            r.tree_scroll_y = 0.0;
            r.refresh_page();
        }
        snap_tree_to_top()
    }

    /// Turns the text to page `index`; a page past the end is not turned to.
    pub(crate) fn detail_page(&mut self, index: usize) {
        if let Some(r) = &mut self.reading {
            let page = r.page_at(index);
            if index > 0 && page.text.is_empty() {
                // The next page after one that said more follows is never empty.
                debug_assert!(
                    !(index == r.page_index + 1 && r.page_has_more),
                    "page {index} is empty after a page that said more follows"
                );
                return;
            }
            r.page_index = index;
            r.show_page(page);
        }
    }

    pub(crate) fn tree_toggle(&mut self, id: NodeId) {
        if let Some(r) = &mut self.reading {
            r.with_tree(|t, v| t.toggle(v, id));
        }
    }

    pub(crate) fn tree_show_more(&mut self, id: NodeId) {
        if let Some(r) = &mut self.reading {
            r.with_tree(|t, v| t.show_more(v, id));
        }
    }

    pub(crate) fn tree_expand_all(&mut self) {
        if let Some(r) = &mut self.reading {
            r.with_tree(|t, v| t.expand_all(v));
        }
    }

    pub(crate) fn tree_collapse_all(&mut self) {
        if let Some(r) = &mut self.reading {
            r.with_tree(|t, v| t.collapse_all(v));
        }
    }

    pub(crate) fn tree_scrolled(&mut self, y: f32) {
        if let Some(r) = &mut self.reading {
            r.tree_scroll_y = y;
        }
    }

    /// Writes the whole text of the detail tab to the clipboard.
    pub(crate) fn copy_detail(&self) -> Task<Message> {
        match self.reading.as_ref().and_then(Reading::full_detail_text) {
            Some(text) => iced::clipboard::write(text),
            None => Task::none(),
        }
    }

    /// Selection, scrolling and copying in the detail text; edits are dropped.
    pub(crate) fn detail_action(&mut self, action: text_editor::Action) {
        if let Some(r) = &mut self.reading
            && !action.is_edit()
        {
            r.detail.perform(action);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::test_support::rec;
    use kafka_explorer_core::DecoderChoice;

    fn r() -> Reading {
        Reading::new("local", "orders", DecoderChoice::Auto)
    }

    // Was `key_and_headers_detail_are_capped` (v1 cut the text at 64 KiB):
    // a multi-megabyte key or header still gives at most one page of text,
    // now with the rest on the next pages.
    #[test]
    fn key_and_headers_detail_are_paged() {
        let mut x = r();
        let mut big = rec(0, 0);
        big.key = Some(vec![0xff; 3_000_000]);
        big.headers = vec![
            ("small".into(), b"v".to_vec()),
            ("blob".into(), vec![0xfe; 3_000_000]),
        ];
        x.window.push(big);
        x.selected = Some((0, 0));
        for tab in [DetailTab::Key, DetailTab::Headers] {
            x.tab = tab;
            let started = std::time::Instant::now();
            x.selection_changed();
            let text = x.detail.text();
            assert!(x.page_has_more, "{tab:?}");
            assert!(
                text.len() <= DETAIL_MAX_BYTES + 2,
                "{tab:?}: {}",
                text.len()
            );
            assert!(started.elapsed() < std::time::Duration::from_secs(20));
        }
        assert!(x.detail.text().starts_with("small"));
        x.tab = DetailTab::Value;
        x.selection_changed();
        assert!(!x.page_has_more);
    }

    #[test]
    fn full_detail_text_is_not_capped() {
        let mut x = r();
        let mut big = rec(0, 0);
        big.value = Decoded::Text("v".repeat(3 * DETAIL_MAX_BYTES));
        big.key = Some(vec![b'k'; 2 * DETAIL_MAX_BYTES]);
        big.headers = vec![("h".into(), vec![b'x'; 2 * DETAIL_MAX_BYTES])];
        x.window.push(big);
        assert_eq!(x.full_detail_text(), None);
        x.selected = Some((0, 0));
        x.tab = DetailTab::Value;
        assert_eq!(x.full_detail_text().unwrap().len(), 3 * DETAIL_MAX_BYTES);
        x.tab = DetailTab::Key;
        assert_eq!(x.full_detail_text().unwrap().len(), 2 * DETAIL_MAX_BYTES);
        x.tab = DetailTab::Headers;
        let headers = x.full_detail_text().unwrap();
        assert!(headers.starts_with("h"), "{}", &headers[..20]);
        assert!(headers.ends_with(&"x".repeat(2 * DETAIL_MAX_BYTES)));
    }
}
