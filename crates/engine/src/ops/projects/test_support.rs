//! Test-only fault injection for project deletion transactions.
use std::{
    path::{Path, PathBuf},
    sync::Mutex,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteFault {
    Rename,
    Cleanup,
}

struct Armed {
    trash_root: PathBuf,
    fault: DeleteFault,
}

static ARMED: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

pub fn arm_delete_fault(trash_root: &Path, fault: DeleteFault) {
    ARMED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(Armed {
            trash_root: trash_root.to_owned(),
            fault,
        });
}

pub fn clear_delete_faults() {
    ARMED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clear();
}

pub(crate) fn take_delete_fault(trash_root: &Path, fault: DeleteFault) -> bool {
    let mut armed = ARMED.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(index) = armed
        .iter()
        .position(|item| item.trash_root == trash_root && item.fault == fault)
    {
        armed.remove(index);
        true
    } else {
        false
    }
}
