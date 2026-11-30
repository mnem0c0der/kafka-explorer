//! The consumer group screen's state: the group's lag per partition.

use iced::Task;
use kafka_explorer_core::{GroupSummary, PartitionLag};

use super::{Load, Selection};
use crate::app::{App, Message};
use crate::strings;

/// The open group of the right pane. Only one of this and `Reading` is open.
#[derive(Debug)]
pub struct GroupView {
    pub profile: String,
    pub group: String,
    pub lag: Load<Vec<PartitionLag>>,
    /// Id of the lag request whose result is awaited; any other id is stale.
    pub request_id: u64,
    /// Vertical offset of the lag table, for `visible_range`.
    pub scroll_y: f32,
}

impl App {
    /// Opens the lag screen of `group`, closing the reading panel.
    pub(crate) fn open_group(&mut self, profile: String, group: String) -> Task<Message> {
        // The form takes the right pane over everything: a selection closes it.
        self.close_form();
        self.close_reading();
        self.close_group_view();
        self.selection = Selection::Group {
            profile: profile.clone(),
            group: group.clone(),
        };
        self.group_view = Some(GroupView {
            profile,
            group,
            lag: Load::Idle,
            request_id: 0,
            scroll_y: 0.0,
        });
        self.request_lag()
    }

    pub(crate) fn refresh_lag(&mut self) -> Task<Message> {
        if self.group_view.is_none() {
            return Task::none();
        }
        if let Some(gv) = &mut self.group_view {
            gv.scroll_y = 0.0;
        }
        self.request_lag()
    }

    /// Starts (or restarts) the lag request of the open group under a new id;
    /// the previous request's answer becomes stale.
    fn request_lag(&mut self) -> Task<Message> {
        if let Some(handle) = self.lag_handle.take() {
            handle.abort();
        }
        let id = self.next_run_id();
        let Some(gv) = &mut self.group_view else {
            return Task::none();
        };
        gv.request_id = id;
        gv.lag = Load::Loading;
        let (profile, group) = (gv.profile.clone(), gv.group.clone());
        let Some(cluster) = self.cluster_of(&profile) else {
            if let Some(gv) = &mut self.group_view {
                gv.lag = Load::Failed(strings::NOT_CONNECTED.to_string());
            }
            return Task::none();
        };
        let (task, handle) =
            Task::perform(async move { cluster.group_lag(&group).await }, move |r| {
                Message::LagLoaded(id, r)
            })
            .abortable();
        self.lag_handle = Some(handle);
        task
    }

    pub(crate) fn lag_loaded(
        &mut self,
        id: u64,
        result: Result<Vec<PartitionLag>, kafka_explorer_core::Error>,
    ) {
        let Some(gv) = &mut self.group_view else {
            return;
        };
        if gv.request_id != id {
            return;
        }
        self.lag_handle = None;
        gv.lag = match result {
            Ok(rows) => Load::Ready(rows),
            Err(e) => Load::Failed(e.to_string()),
        };
    }

    /// Stops the lag request; the screen shows "not loaded" with "Refresh".
    /// The request moves to a fresh id, so its late answer is dropped.
    pub(crate) fn cancel_lag(&mut self) {
        if self
            .group_view
            .as_ref()
            .is_none_or(|gv| gv.lag != Load::Loading)
        {
            return;
        }
        if let Some(handle) = self.lag_handle.take() {
            handle.abort();
        }
        let id = self.next_run_id();
        if let Some(gv) = &mut self.group_view {
            gv.request_id = id;
            gv.lag = Load::Idle;
        }
    }

    pub(crate) fn lag_scrolled(&mut self, y: f32) {
        if let Some(gv) = &mut self.group_view {
            gv.scroll_y = y;
        }
    }

    /// Closes the group screen and drops the answer still awaited.
    pub(crate) fn close_group_view(&mut self) {
        if let Some(handle) = self.lag_handle.take() {
            handle.abort();
        }
        if self.group_view.take().is_some() {
            // A fresh id, so nothing already in flight can match a later view.
            self.next_run_id();
        }
        self.close_monitor();
    }

    /// The group's entry in the loaded group list, if it is still there.
    pub fn group_summary(&self, gv: &GroupView) -> Option<&GroupSummary> {
        match &self.clusters.get(&gv.profile)?.groups {
            Load::Ready(list) => list.iter().find(|g| g.name == gv.group),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use kafka_explorer_core::{Error, GroupSummary, PartitionLag};

    use crate::app::Message;
    use crate::app::test_support::connected_app;
    use crate::state::{Load, Selection};

    fn row() -> PartitionLag {
        PartitionLag {
            topic: "orders".into(),
            partition: 0,
            committed: 7,
            end: 10,
            lag: 3,
        }
    }

    #[test]
    fn selecting_group_loads_lag_and_stops_reading() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        let _ = a.update(Message::ReadStart);
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        assert!(a.reading.is_none());
        assert!(a.read_handle.is_none());
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Loading);
    }

    #[test]
    fn lag_result_is_shown_and_stale_result_ignored() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let id = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::LagLoaded(id + 1, Ok(vec![])));
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Loading);
        let _ = a.update(Message::LagLoaded(id, Ok(vec![row()])));
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Ready(vec![row()]));
    }

    #[test]
    fn lag_error_is_shown_in_place() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let id = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::LagLoaded(
            id,
            Err(Error::Timeout {
                detail: "slow".into(),
            }),
        ));
        assert!(
            matches!(&a.group_view.as_ref().unwrap().lag, Load::Failed(m) if m.contains("slow"))
        );
    }

    #[test]
    fn late_result_after_the_view_was_closed_is_dropped() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let id = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::SelectTopic("local".into(), "orders".into()));
        assert!(a.group_view.is_none());
        assert!(a.lag_handle.is_none());
        let _ = a.update(Message::LagLoaded(id, Ok(vec![row()])));
        assert!(a.group_view.is_none());
        assert!(a.reading.is_some());
        // Disconnect closes it too, and a late result does not bring it back.
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let id = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::Disconnect("local".into()));
        assert!(a.group_view.is_none());
        let _ = a.update(Message::LagLoaded(id, Ok(vec![row()])));
        assert!(a.group_view.is_none());
    }

    #[test]
    fn reselecting_and_refreshing_take_a_new_request_id() {
        let mut a = connected_app("local");
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let first = a.group_view.as_ref().unwrap().request_id;
        let _ = a.update(Message::LagLoaded(first, Ok(vec![row()])));
        let _ = a.update(Message::RefreshLag);
        let second = a.group_view.as_ref().unwrap().request_id;
        assert!(second > first);
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Loading);
        // The first answer arrives late: ignored.
        let _ = a.update(Message::LagLoaded(first, Ok(vec![])));
        assert_eq!(a.group_view.as_ref().unwrap().lag, Load::Loading);
        let _ = a.update(Message::SelectGroup("local".into(), "audit".into()));
        let third = a.group_view.as_ref().unwrap().request_id;
        assert!(third > second);
        assert_eq!(a.group_view.as_ref().unwrap().group, "audit");
        assert_eq!(
            a.selection,
            Selection::Group {
                profile: "local".into(),
                group: "audit".into()
            }
        );
    }

    #[test]
    fn header_info_comes_from_the_loaded_group_list() {
        let mut a = connected_app("local");
        a.clusters.get_mut("local").unwrap().groups = Load::Ready(vec![GroupSummary {
            name: "billing".into(),
            state: "Stable".into(),
            members: 2,
        }]);
        let _ = a.update(Message::SelectGroup("local".into(), "billing".into()));
        let gv = a.group_view.as_ref().unwrap();
        assert_eq!(a.group_summary(gv).unwrap().members, 2);
        let _ = a.update(Message::SelectGroup("local".into(), "gone".into()));
        let gv = a.group_view.as_ref().unwrap();
        assert!(a.group_summary(gv).is_none());
    }
}
