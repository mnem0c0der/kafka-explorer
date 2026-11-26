//! Application state types (no drawing code).

pub mod groups;
pub mod profile_form;
pub mod reading;
pub mod secrets;
pub mod sidebar;

pub use groups::GroupView;
pub use profile_form::{FormField, ProfileForm};
pub use reading::{DetailTab, Pane, ReadField, ReadStatus, Reading, StartChoice};
pub use sidebar::{ClusterState, Connection, ListKind, Load, Masked, Selection};
