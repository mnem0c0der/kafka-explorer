//! Application state types (no drawing code).

pub mod columns;
pub mod detail;
pub mod groups;
pub mod layout;
pub mod metrics;
pub mod monitor;
pub mod pager;
pub mod profile_form;
pub mod reading;
pub mod secrets;
pub mod sidebar;
pub mod tree;
pub mod updates;

pub use detail::DetailMode;
pub use groups::GroupView;
pub use profile_form::{FormField, ProfileForm};
pub use reading::{DetailTab, Pane, ReadField, ReadStatus, Reading, StartChoice};
pub use sidebar::{ClusterState, Connection, ListKind, Load, Masked, Selection};
