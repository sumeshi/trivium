#[path = "../support/bound_eval.rs"]
pub mod bound_eval;
#[path = "../common/mod.rs"]
mod common;

mod ipc_cells;
mod precision;
mod value_preservation;
mod value_utils;
mod value_validation;
mod wire_contract;

use common::{import, workspace};
