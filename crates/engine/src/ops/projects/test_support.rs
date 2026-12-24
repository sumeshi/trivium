//! Test-only fault injection for project deletion transactions.
use std::{
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteFault {
    Rename,
    Cleanup,
}

struct Armed {
    id: u64,
    trash_root: PathBuf,
    fault: DeleteFault,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);
static ARMED: Mutex<Vec<Armed>> = Mutex::new(Vec::new());

pub struct DeleteFaultGuard {
    id: u64,
}

impl Drop for DeleteFaultGuard {
    fn drop(&mut self) {
        ARMED
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|item| item.id != self.id);
    }
}

pub fn arm_delete_fault(trash_root: &Path, fault: DeleteFault) -> DeleteFaultGuard {
    let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
    ARMED
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .push(Armed {
            id,
            trash_root: trash_root.to_owned(),
            fault,
        });
    DeleteFaultGuard { id }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guards_are_scoped_to_their_own_root_and_do_not_clear_other_faults() {
        let first = Path::new("workspace-a/trash");
        let second = Path::new("workspace-b/trash");
        let first_guard = arm_delete_fault(first, DeleteFault::Rename);
        let second_guard = arm_delete_fault(second, DeleteFault::Rename);
        drop(first_guard);
        assert!(!take_delete_fault(first, DeleteFault::Rename));
        assert!(take_delete_fault(second, DeleteFault::Rename));
        drop(second_guard);
    }

    #[test]
    fn duplicate_faults_on_the_same_root_keep_their_own_guards() {
        let root = Path::new("workspace/shared-trash");
        let first = arm_delete_fault(root, DeleteFault::Cleanup);
        let second = arm_delete_fault(root, DeleteFault::Cleanup);
        assert!(take_delete_fault(root, DeleteFault::Cleanup));
        drop(first);
        assert!(take_delete_fault(root, DeleteFault::Cleanup));
        drop(second);
        assert!(!take_delete_fault(root, DeleteFault::Cleanup));
    }
}
