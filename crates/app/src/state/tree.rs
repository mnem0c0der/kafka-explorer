//! The field tree of a JSON-shaped value (a decoded Protobuf message or a
//! JSON document): which nodes are open and the flat list of rows on screen.
//!
//! The model never copies the value and keeps no reference into it: the
//! record lives in the message window and can be evicted. It keeps node ids,
//! the open nodes, the subtree sizes of containers and the visible rows; each
//! operation is handed the value again. Every walk is iterative, so nesting
//! depth cannot overflow the stack.

use std::collections::HashMap;

use serde_json::Value;

/// Open level after level while the visible rows stay within this many.
pub const AUTO_EXPAND_ROWS: usize = 2_000;
/// Most children of one node shown at a time; a "More" row shows the next ones.
pub const CHILD_PAGE: usize = 10_000;
/// Most characters of a scalar or a key in a row; a longer one is cut with `…`.
pub const PREVIEW_CHARS: usize = 200;

/// The number of a node in a depth-first (pre-order) walk of the value; the
/// root is 0. A "More" row carries the id of the first child it hides.
pub type NodeId = u32;

#[derive(Debug, Clone, PartialEq)]
pub enum RowKind {
    /// A string (quoted, with JSON escapes), number, boolean or null, as JSON
    /// writes it, cut to `PREVIEW_CHARS` characters plus `…`.
    Scalar(String),
    Object {
        len: usize,
    },
    Array {
        len: usize,
    },
    /// The rest of a node's children, `hidden` of them.
    More {
        hidden: usize,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct TreeRow {
    pub id: NodeId,
    pub depth: u16,
    /// The field name or array index; `None` for the root and "More" rows.
    pub label: Option<String>,
    pub kind: RowKind,
    pub expanded: bool,
}

pub struct Tree {
    /// The visible rows, top to bottom; ids grow strictly down the list.
    rows: Vec<TreeRow>,
    /// For each row, the position of its node among its parent's children
    /// (for a "More" row, of the first child it hides).
    steps: Vec<u32>,
    /// Open containers and how many of their children are shown.
    open: HashMap<NodeId, usize>,
    /// The number of nodes under each non-empty container, itself included, by id.
    sizes: Vec<(NodeId, u32)>,
}

/// The children of a container with their labels.
enum Kids<'a> {
    Array(std::iter::Enumerate<std::slice::Iter<'a, Value>>),
    Object(serde_json::map::Iter<'a>),
}

impl<'a> Iterator for Kids<'a> {
    type Item = (String, &'a Value);
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Kids::Array(items) => items.next().map(|(i, v)| (i.to_string(), v)),
            Kids::Object(entries) => entries.next().map(|(k, v)| (cut(k), v)),
        }
    }
}

/// The children of a container, without labels.
enum Values<'a> {
    Array(std::slice::Iter<'a, Value>),
    Object(serde_json::map::Values<'a>),
}

impl<'a> Iterator for Values<'a> {
    type Item = &'a Value;
    fn next(&mut self) -> Option<&'a Value> {
        match self {
            Values::Array(items) => items.next(),
            Values::Object(values) => values.next(),
        }
    }
}

/// The children of `v`; nothing for a scalar.
fn values(v: &Value) -> Values<'_> {
    match v {
        Value::Array(a) => Values::Array(a.iter()),
        Value::Object(m) => Values::Object(m.values()),
        _ => Values::Array([].iter()),
    }
}

/// The children of `v` from the `from`-th on; nothing for a scalar.
fn kids(v: &Value, from: usize) -> Kids<'_> {
    match v {
        Value::Array(a) => {
            let from = from.min(a.len());
            let mut items = a.iter().enumerate();
            if from > 0 {
                items.nth(from - 1);
            }
            Kids::Array(items)
        }
        Value::Object(m) => {
            let mut entries = m.iter();
            if from > 0 {
                entries.nth(from - 1);
            }
            Kids::Object(entries)
        }
        _ => Kids::Array([].iter().enumerate()),
    }
}

/// The number of children of a container; 0 for a scalar.
fn len(v: &Value) -> usize {
    match v {
        Value::Array(a) => a.len(),
        Value::Object(m) => m.len(),
        _ => 0,
    }
}

/// `text` cut to `PREVIEW_CHARS` characters plus `…` when it is longer.
fn cut(text: &str) -> String {
    match text.char_indices().nth(PREVIEW_CHARS) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_string(),
    }
}

/// A scalar as JSON writes it, cut to `PREVIEW_CHARS` characters plus `…`.
/// Only the start of a long string is escaped.
fn scalar_preview(v: &Value) -> String {
    let written = match v {
        Value::String(s) => {
            let head = match s.char_indices().nth(PREVIEW_CHARS + 1) {
                Some((end, _)) => &s[..end],
                None => s.as_str(),
            };
            let quoted = serde_json::to_string(head).unwrap_or_default();
            if head.len() < s.len() {
                // Longer than any preview: cut below, without the closing quote.
                return format!(
                    "{}…",
                    quoted.chars().take(PREVIEW_CHARS).collect::<String>()
                );
            }
            quoted
        }
        other => other.to_string(),
    };
    cut(&written)
}

/// The row kind of `v`.
fn kind(v: &Value) -> RowKind {
    match v {
        Value::Array(a) => RowKind::Array { len: a.len() },
        Value::Object(m) => RowKind::Object { len: m.len() },
        scalar => RowKind::Scalar(scalar_preview(scalar)),
    }
}

fn id(n: usize) -> NodeId {
    NodeId::try_from(n).unwrap_or(NodeId::MAX)
}

fn depth(d: usize) -> u16 {
    u16::try_from(d).unwrap_or(u16::MAX)
}

/// How rows are built under a node.
#[derive(Clone, Copy)]
enum Fill {
    /// Open nodes are the ones in `open`.
    Follow,
    /// Every container is opened while the rows stay under `limit`; the
    /// containers met after that stay closed, and open ones stop at a "More" row.
    OpenAll { limit: usize },
}

/// A container being walked while rows are built.
struct Frame<'a> {
    node: NodeId,
    kids: Kids<'a>,
    /// Depth of the children.
    depth: usize,
    /// Position and id of the next child.
    next: usize,
    next_id: NodeId,
    /// Children shown and in all.
    end: usize,
    total: usize,
}

impl Tree {
    /// The tree of `value`, opened level by level from the root while the
    /// visible rows stay within `AUTO_EXPAND_ROWS`.
    pub fn new(value: &Value) -> Tree {
        let mut tree = Tree {
            rows: Vec::new(),
            steps: Vec::new(),
            open: HashMap::new(),
            sizes: subtree_sizes(value),
        };
        tree.auto_open(value);
        tree.rebuild(value, Fill::Follow);
        tree
    }

    /// The visible rows, top to bottom.
    pub fn rows(&self) -> &[TreeRow] {
        &self.rows
    }

    /// Opens or closes the object or array `id`. Closing keeps which nodes
    /// under it are open, so they open again with it; the node itself opens
    /// again with its first `CHILD_PAGE` children, whatever "More" had shown.
    pub fn toggle(&mut self, value: &Value, id: NodeId) {
        let Some(i) = self.row_of(id) else {
            return;
        };
        let row = &self.rows[i];
        if !matches!(row.kind, RowKind::Object { len } | RowKind::Array { len } if len > 0) {
            return;
        }
        if row.expanded {
            let end = self.subtree_end(i);
            self.rows.drain(i + 1..end);
            self.steps.drain(i + 1..end);
            self.rows[i].expanded = false;
            self.open.remove(&id);
            return;
        }
        let Some(node) = self.node_at(value, i) else {
            return;
        };
        let shown = len(node).min(CHILD_PAGE);
        self.open.insert(id, shown);
        let d = usize::from(self.rows[i].depth);
        let (rows, steps) = self.build(node, id, d + 1, 0, id + 1, shown, Fill::Follow);
        self.rows[i].expanded = true;
        self.rows.splice(i + 1..i + 1, rows);
        self.steps.splice(i + 1..i + 1, steps);
    }

    /// Shows the next `CHILD_PAGE` children in place of the "More" row `id`.
    pub fn show_more(&mut self, value: &Value, id: NodeId) {
        let Some(i) = self.row_of(id) else {
            return;
        };
        if !matches!(self.rows[i].kind, RowKind::More { .. }) {
            return;
        }
        let Some(p) = self.parent_of(i) else {
            return;
        };
        let Some(parent) = self.node_at(value, p) else {
            return;
        };
        let parent_id = self.rows[p].id;
        let from = usize::try_from(self.steps[i]).unwrap_or(usize::MAX);
        let to = len(parent).min(from.saturating_add(CHILD_PAGE));
        self.open.insert(parent_id, to);
        let d = usize::from(self.rows[i].depth);
        let (rows, steps) = self.build(parent, parent_id, d, from, id, to, Fill::Follow);
        self.rows.splice(i..=i, rows);
        self.steps.splice(i..=i, steps);
    }

    /// Opens every node, depth first, until `AUTO_EXPAND_ROWS * 10` rows are
    /// shown; the rest stays closed or behind "More" rows.
    pub fn expand_all(&mut self, value: &Value) {
        self.open.clear();
        self.rebuild(
            value,
            Fill::OpenAll {
                limit: AUTO_EXPAND_ROWS * 10,
            },
        );
    }

    /// Closes every node; only the root row is left.
    pub fn collapse_all(&mut self, value: &Value) {
        self.open.clear();
        self.rebuild(value, Fill::Follow);
    }

    /// The row of node `id`; rows are sorted by id.
    fn row_of(&self, id: NodeId) -> Option<usize> {
        self.rows.binary_search_by_key(&id, |r| r.id).ok()
    }

    /// The first row after row `i`'s subtree.
    fn subtree_end(&self, i: usize) -> usize {
        let d = self.rows[i].depth;
        self.rows[i + 1..]
            .iter()
            .position(|r| r.depth <= d)
            .map_or(self.rows.len(), |n| i + 1 + n)
    }

    /// The row of row `i`'s parent: the nearest row above it one level up.
    fn parent_of(&self, i: usize) -> Option<usize> {
        let d = self.rows[i].depth.checked_sub(1)?;
        self.rows[..i].iter().rposition(|r| r.depth == d)
    }

    /// The node of row `i`, found from the root through its ancestors' rows:
    /// an array item by position, a field by its name when the row shows it whole.
    fn node_at<'v>(&self, value: &'v Value, i: usize) -> Option<&'v Value> {
        let mut path = vec![i];
        let mut at = i;
        while let Some(p) = self.parent_of(at) {
            path.push(p);
            at = p;
        }
        if self.rows[at].id != 0 {
            return None;
        }
        let mut node = value;
        for &row in path.iter().rev().skip(1) {
            let step = usize::try_from(self.steps[row]).ok()?;
            node = match node {
                Value::Array(a) => a.get(step)?,
                Value::Object(m) => match self.rows[row].label.as_deref() {
                    Some(name) if name.chars().count() <= PREVIEW_CHARS => m.get(name)?,
                    _ => m.values().nth(step)?,
                },
                _ => return None,
            };
        }
        Some(node)
    }

    /// The nodes in the subtree of `node` (1 for a scalar or an empty container).
    fn size(&self, node: &Value, id: NodeId) -> NodeId {
        if len(node) == 0 {
            return 1;
        }
        match self.sizes.binary_search_by_key(&id, |s| s.0) {
            Ok(i) => self.sizes[i].1,
            Err(_) => 1,
        }
    }

    /// Opens whole levels, breadth first, while the visible rows after opening
    /// a level stay within `AUTO_EXPAND_ROWS`; the first level that would
    /// pass it stays closed.
    fn auto_open(&mut self, value: &Value) {
        let shows = |n: &Value| {
            let l = len(n);
            l.min(CHILD_PAGE) + usize::from(l > CHILD_PAGE)
        };
        let mut rows = 1usize;
        let mut level: Vec<(&Value, NodeId)> = Vec::new();
        if len(value) > 0 {
            level.push((value, 0));
        }
        while !level.is_empty() {
            let added: usize = level.iter().map(|(n, _)| shows(n)).sum();
            if rows + added > AUTO_EXPAND_ROWS {
                break;
            }
            let mut next = Vec::new();
            for &(node, node_id) in &level {
                let mut child_id = node_id + 1;
                for child in values(node).take(CHILD_PAGE) {
                    if len(child) > 0 {
                        next.push((child, child_id));
                    }
                    child_id += self.size(child, child_id);
                }
            }
            for &(node, node_id) in &level {
                self.open.insert(node_id, len(node).min(CHILD_PAGE));
            }
            rows += added;
            level = next;
        }
    }

    /// Builds all rows from the root.
    fn rebuild(&mut self, value: &Value, fill: Fill) {
        let mut root = TreeRow {
            id: 0,
            depth: 0,
            label: None,
            kind: kind(value),
            expanded: false,
        };
        let total = len(value);
        let shown = match fill {
            Fill::Follow => self.open.get(&0).map(|&n| n.min(total)),
            Fill::OpenAll { limit } => (total > 0 && limit > 1).then(|| total.min(CHILD_PAGE)),
        };
        let (mut rows, mut steps) = (Vec::new(), Vec::new());
        if let Some(shown) = shown.filter(|_| total > 0) {
            root.expanded = true;
            self.open.insert(0, shown);
            (rows, steps) = self.build(value, 0, 1, 0, 1, shown, fill);
        }
        rows.insert(0, root);
        steps.insert(0, 0);
        self.rows = rows;
        self.steps = steps;
    }

    /// The rows of children `from..end` of `node` (id `node_id`; its children
    /// at depth `child_depth`, child `from` having id `first_id`) and of their
    /// open subtrees, then a "More" row when children are left. Iterative.
    #[allow(clippy::too_many_arguments)]
    fn build(
        &mut self,
        node: &Value,
        node_id: NodeId,
        child_depth: usize,
        from: usize,
        first_id: NodeId,
        end: usize,
        fill: Fill,
    ) -> (Vec<TreeRow>, Vec<u32>) {
        let mut rows = Vec::new();
        let mut steps = Vec::new();
        let mut stack = vec![Frame {
            node: node_id,
            kids: kids(node, from),
            depth: child_depth,
            next: from,
            next_id: first_id,
            end,
            total: len(node),
        }];
        while let Some(frame) = stack.last_mut() {
            let full = matches!(fill, Fill::OpenAll { limit } if rows.len() >= limit);
            if frame.next >= frame.end || full {
                if full && frame.next < frame.end {
                    // Out of room: the node shows the children built so far.
                    frame.end = frame.next;
                    self.open.insert(frame.node, frame.next);
                }
                if frame.end < frame.total {
                    rows.push(TreeRow {
                        id: frame.next_id,
                        depth: depth(frame.depth),
                        label: None,
                        kind: RowKind::More {
                            hidden: frame.total - frame.end,
                        },
                        expanded: false,
                    });
                    steps.push(id(frame.end));
                }
                stack.pop();
                continue;
            }
            let Some((label, child)) = frame.kids.next() else {
                frame.end = frame.next;
                continue;
            };
            let child_id = frame.next_id;
            let step = id(frame.next);
            let child_depth = frame.depth;
            frame.next += 1;
            frame.next_id = frame.next_id.saturating_add(self.size(child, child_id));
            let total = len(child);
            let shown = match fill {
                Fill::Follow => self.open.get(&child_id).map(|&n| n.min(total)),
                // The child's own row is pushed below: leave room for one of its children.
                Fill::OpenAll { limit } => (rows.len() + 1 < limit).then(|| total.min(CHILD_PAGE)),
            }
            .filter(|_| total > 0);
            rows.push(TreeRow {
                id: child_id,
                depth: depth(child_depth),
                label: Some(label),
                kind: kind(child),
                expanded: shown.is_some(),
            });
            steps.push(step);
            if let Some(shown) = shown {
                if matches!(fill, Fill::OpenAll { .. }) {
                    self.open.insert(child_id, shown);
                }
                stack.push(Frame {
                    node: child_id,
                    kids: kids(child, 0),
                    depth: child_depth + 1,
                    next: 0,
                    next_id: child_id + 1,
                    end: shown,
                    total,
                });
            }
        }
        (rows, steps)
    }
}

/// The subtree size of every non-empty container, by id, in one iterative walk.
fn subtree_sizes(value: &Value) -> Vec<(NodeId, u32)> {
    let mut sizes = Vec::new();
    // Open containers: their slot in `sizes` and their remaining children.
    let mut stack: Vec<(usize, Values<'_>)> = Vec::new();
    let mut next: usize = 0;
    let visit = |v: &Value, sizes: &mut Vec<(NodeId, u32)>, next: &mut usize| {
        let node = *next;
        *next += 1;
        (len(v) > 0).then(|| {
            sizes.push((id(node), 0));
            sizes.len() - 1
        })
    };
    if let Some(slot) = visit(value, &mut sizes, &mut next) {
        stack.push((slot, values(value)));
    }
    while let Some((slot, children)) = stack.last_mut() {
        match children.next() {
            Some(child) => {
                if let Some(child_slot) = visit(child, &mut sizes, &mut next) {
                    stack.push((child_slot, values(child)));
                }
            }
            None => {
                let slot = *slot;
                let first = usize::try_from(sizes[slot].0).unwrap_or(usize::MAX);
                sizes[slot].1 = id(next - first);
                stack.pop();
            }
        }
    }
    sizes
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn labels(t: &Tree) -> Vec<String> {
        t.rows()
            .iter()
            .map(|r| {
                format!(
                    "{}{}",
                    "  ".repeat(r.depth as usize),
                    r.label.clone().unwrap_or_default()
                )
            })
            .collect()
    }

    #[test]
    fn small_value_is_fully_expanded() {
        let v = json!({"id": 4, "total": {"currency": "RUB", "units": 400}, "tags": ["a", "b"]});
        let t = Tree::new(&v);
        assert_eq!(
            labels(&t),
            vec![
                "",
                "  id",
                "  total",
                "    currency",
                "    units",
                "  tags",
                "    0",
                "    1"
            ]
        );
        assert_eq!(t.rows()[0].kind, RowKind::Object { len: 3 });
        assert_eq!(t.rows()[1].kind, RowKind::Scalar("4".into()));
        assert_eq!(t.rows()[3].kind, RowKind::Scalar("\"RUB\"".into()));
        assert_eq!(t.rows()[5].kind, RowKind::Array { len: 2 });
    }

    #[test]
    fn toggle_collapses_and_restores_a_subtree() {
        let v = json!({"a": {"b": {"c": 1}}, "d": 2});
        let mut t = Tree::new(&v);
        let a = t
            .rows()
            .iter()
            .find(|r| r.label.as_deref() == Some("a"))
            .unwrap()
            .id;
        t.toggle(&v, a);
        assert_eq!(labels(&t), vec!["", "  a", "  d"]);
        t.toggle(&v, a);
        assert_eq!(labels(&t), vec!["", "  a", "    b", "      c", "  d"]);
    }

    #[test]
    fn auto_expand_stops_at_the_row_budget() {
        let big: Vec<_> = (0..500).map(|i| json!({"i": i, "x": [1, 2, 3]})).collect();
        let v = json!({ "items": big });
        let t = Tree::new(&v);
        assert!(t.rows().len() <= AUTO_EXPAND_ROWS);
        // The objects open (1 502 rows); their `x` arrays would pass the budget.
        // (The plan's test asked for a closed object; the controller's ruling
        // in fix round 1 asks for any closed container.)
        assert!(t.rows().iter().any(
            |r| !r.expanded && matches!(r.kind, RowKind::Object { .. } | RowKind::Array { .. })
        ));
    }

    #[test]
    fn a_large_message_opens_its_root_and_leaves_the_big_array_closed() {
        let rows: Vec<_> = (0..15_000)
            .map(|n| json!({"n": n, "text": format!("ünïcödé {n}")}))
            .collect();
        let v = json!({"id": 1, "rows": rows});
        let t = Tree::new(&v);
        assert_eq!(labels(&t), vec!["", "  id", "  rows"]);
        assert!(t.rows()[0].expanded);
        assert_eq!(t.rows()[2].kind, RowKind::Array { len: 15_000 });
        assert!(!t.rows()[2].expanded);
    }

    #[test]
    fn a_root_array_too_long_for_the_budget_stays_closed() {
        let v = json!((0..1_000_000).collect::<Vec<u32>>());
        let t = Tree::new(&v);
        assert_eq!(t.rows().len(), 1);
        assert!(!t.rows()[0].expanded);
        // A small document is still opened whole.
        let v = json!({"a": {"b": [1, {"c": [2]}]}});
        let t = Tree::new(&v);
        assert_eq!(t.rows().len(), 7);
        assert!(
            t.rows()
                .iter()
                .all(|r| r.expanded || matches!(r.kind, RowKind::Scalar(_)))
        );
    }

    #[test]
    fn huge_array_is_paged_and_fast() {
        let v = json!((0..1_000_000).collect::<Vec<u32>>());
        let started = std::time::Instant::now();
        let mut t = Tree::new(&v);
        let root = t.rows()[0].id;
        if !t.rows()[0].expanded {
            t.toggle(&v, root);
        }
        assert_eq!(t.rows().len(), 1 + CHILD_PAGE + 1);
        assert_eq!(
            t.rows().last().unwrap().kind,
            RowKind::More {
                hidden: 1_000_000 - CHILD_PAGE
            }
        );
        let more = t.rows().last().unwrap().id;
        t.show_more(&v, more);
        assert_eq!(t.rows().len(), 1 + 2 * CHILD_PAGE + 1);
        assert!(started.elapsed() < std::time::Duration::from_secs(20));
    }

    #[test]
    fn deep_nesting_does_not_overflow() {
        let mut v = json!(1);
        for _ in 0..5_000 {
            // Not `json!([v])`: the macro copies `v` through serde_json's
            // recursive serializer, which overflows the test thread's stack by itself.
            v = serde_json::Value::Array(vec![v]);
        }
        let mut t = Tree::new(&v);
        t.expand_all(&v);
        t.collapse_all(&v);
        assert_eq!(t.rows().len(), 1);
    }

    #[test]
    fn expand_all_is_bounded_and_collapse_all_keeps_the_root() {
        let big: Vec<_> = (0..50_000).map(|i| json!({ "i": i })).collect();
        let v = json!(big);
        let mut t = Tree::new(&v);
        t.expand_all(&v);
        assert!(t.rows().len() <= AUTO_EXPAND_ROWS * 10 + CHILD_PAGE + 2);
        t.collapse_all(&v);
        assert_eq!(t.rows().len(), 1);
    }

    #[test]
    fn long_scalars_are_previewed_not_copied() {
        let v = json!({"blob": "x".repeat(5_000_000)});
        let t = Tree::new(&v);
        match &t.rows()[1].kind {
            RowKind::Scalar(s) => assert!(s.chars().count() <= 201),
            k => panic!("{k:?}"),
        }
    }

    #[test]
    fn ids_are_depth_first_numbers_and_more_rows_continue_them() {
        let v = json!({"a": [1, {"b": 2}], "c": 3});
        let t = Tree::new(&v);
        let ids: Vec<NodeId> = t.rows().iter().map(|r| r.id).collect();
        assert_eq!(ids, vec![0, 1, 2, 3, 4, 5]);
        let mut items: Vec<serde_json::Value> = vec![json!({"x": 1}); CHILD_PAGE + 5];
        items[0] = json!({"x": [1, 2]});
        let v = json!(items);
        let mut t = Tree::new(&v);
        t.toggle(&v, 0);
        let more = t.rows().last().unwrap().clone();
        // Root, the first item (4 nodes), then two nodes per item.
        assert_eq!(more.id as usize, 1 + 4 + 2 * (CHILD_PAGE - 1));
        assert_eq!(more.kind, RowKind::More { hidden: 5 });
        t.show_more(&v, more.id);
        assert_eq!(t.rows().len(), 1 + CHILD_PAGE + 5);
        assert_eq!(t.rows().last().unwrap().label.as_deref(), Some("10004"));
        // The last item opens: its field is found by id from the rows.
        let last = t.rows().last().unwrap().id;
        t.toggle(&v, last);
        assert_eq!(t.rows().last().unwrap().kind, RowKind::Scalar("1".into()));
    }

    #[test]
    fn scalars_are_written_as_json_and_long_ones_visibly_cut() {
        let long_key = "k".repeat(300);
        let v = json!({"s": "a\"b\n", "n": -1.5, "t": true, "z": null, "cut": "é".repeat(300), &long_key: 1});
        let t = Tree::new(&v);
        let kinds: Vec<RowKind> = t.rows()[1..5].iter().map(|r| r.kind.clone()).collect();
        assert_eq!(
            kinds,
            ["\"a\\\"b\\n\"", "-1.5", "true", "null"]
                .map(|s| RowKind::Scalar(s.into()))
                .to_vec()
        );
        let RowKind::Scalar(cut) = &t.rows()[5].kind else {
            panic!()
        };
        assert_eq!(cut.chars().count(), PREVIEW_CHARS + 1);
        assert!(cut.starts_with("\"éé") && cut.ends_with('…'));
        let key = t.rows()[6].label.as_deref().unwrap();
        assert_eq!(key.chars().count(), PREVIEW_CHARS + 1);
        assert!(key.ends_with('…'));
        // An escaped string that grows past the limit is cut too.
        let v = json!({"q": "\"".repeat(150)});
        let t = Tree::new(&v);
        let RowKind::Scalar(q) = &t.rows()[1].kind else {
            panic!()
        };
        assert!(q.chars().count() == PREVIEW_CHARS + 1 && q.ends_with('…'));
    }

    #[test]
    fn keys_keep_their_source_order_and_long_keys_still_resolve() {
        let v: serde_json::Value = serde_json::from_str(&format!(
            r#"{{"z": 1, "{}": {{"in": 2}}, "a": 3}}"#,
            "w".repeat(250)
        ))
        .unwrap();
        let mut t = Tree::new(&v);
        let labels: Vec<String> = t.rows().iter().filter_map(|r| r.label.clone()).collect();
        assert_eq!(labels[0], "z");
        assert!(labels[1].starts_with("www"));
        assert_eq!(labels[2], "in");
        assert_eq!(labels[3], "a");
        let id = t.rows()[2].id;
        t.toggle(&v, id);
        t.toggle(&v, id);
        assert_eq!(t.rows()[3].kind, RowKind::Scalar("2".into()));
    }

    #[test]
    fn toggling_a_scalar_or_an_unknown_id_changes_nothing() {
        let v = json!({"a": 1, "b": {}});
        let mut t = Tree::new(&v);
        let before = t.rows().to_vec();
        t.toggle(&v, 1);
        t.toggle(&v, 2);
        t.toggle(&v, 99);
        t.show_more(&v, 1);
        assert_eq!(t.rows(), before.as_slice());
    }

    #[test]
    fn expand_all_leaves_the_rest_behind_more_rows() {
        let big: Vec<_> = (0..50_000).map(|i| json!({ "i": i })).collect();
        let v = json!(big);
        let mut t = Tree::new(&v);
        t.expand_all(&v);
        let more = t.rows().last().unwrap().clone();
        let RowKind::More { hidden } = more.kind else {
            panic!("{more:?}")
        };
        let shown = t
            .rows()
            .iter()
            .filter(|r| r.depth == 1 && r.label.is_some())
            .count();
        assert_eq!(shown + hidden, 50_000);
        t.show_more(&v, more.id);
        let after = t
            .rows()
            .iter()
            .filter(|r| r.depth == 1 && r.label.is_some())
            .count();
        assert_eq!(after, shown + CHILD_PAGE);
    }
}
