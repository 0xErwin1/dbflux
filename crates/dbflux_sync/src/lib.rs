#![forbid(unsafe_code)]

//! The sync engine, with no interface code. What decides is pure: no disk, no
//! network and no clock, see [`plan`]. [`Engine`] runs it: it reads the feed
//! with `dbflux_sync_client` and the local items with
//! `dbflux_storage::change_tracking`, one round at a time. [`SyncStore`] keeps
//! what the client needs between runs in the database of DBFlux.
//!
//! What the person decides is on [`Engine`] too, and is called between rounds:
//! [`Engine::preview`] and [`Engine::accept`] for a first sync,
//! [`Engine::set_kind`] to turn a kind on or off, [`Engine::directions`] and
//! [`Engine::set_directions`] for whether each kind uploads and downloads on
//! this desktop, and [`Engine::kinds`].
//!
//! What a view asks of an item that is not whole is here too:
//! [`Engine::lacking`] tells the references it names that are not here, and
//! [`Engine::editable`] whether the person can edit it here.
//!
//! [`Engine::name_device`] and [`Engine::device_names`] are the names of the
//! devices, which are no kind of items.

mod body;
mod choice;
mod kind;
mod plan;
mod push;
mod refs;
mod round;
mod stores;

pub use body::{Body, DeviceInfo, FORMAT, NotUnderstood, PREFERENCES, PREFERENCES_ID};
pub use choice::{KindPreference, KindStep, OFFERED, Preferences, kind_steps};
pub use dbflux_storage::KindDirections;
pub use plan::{AccountChoice, FirstSyncCounts, Incoming, Local, Notice, Plan, plan};
pub use push::{PushOrder, push_order};
pub use refs::{Lacking, Ref};
pub use round::{
    Choice, ChoiceError, Difference, Engine, Held, HeldWhy, KindPreview, KindState, NotSet,
    Preview, Round, RoundError, Stopped, kind_states,
};
pub use stores::SyncStore;
