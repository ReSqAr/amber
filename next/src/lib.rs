//! An experiment: amber's core - track, scan, sync, transfer - rebuilt on
//! one database, a log that syncs by version vector, a single remote
//! abstraction and a protocol that runs over a pipe.

pub mod bucket;
pub mod credentials;
pub mod model;
pub mod objects;
pub mod ops;
pub mod remote;
pub mod repo;
pub mod scan;
pub mod store;
pub mod ui;
pub mod wire;
