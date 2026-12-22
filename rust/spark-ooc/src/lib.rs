//! Native, bounded-memory Spark RAD conversion.

pub mod rad_stream;
mod records;
mod storage;
mod input;
mod partition;
mod subtree;
mod assembly;
mod resources;
pub mod validate;
mod rad_index;
mod job;
pub use job::dispatch;
mod faults;
