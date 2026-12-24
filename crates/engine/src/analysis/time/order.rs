use super::Event;
use crate::{
    error::AppError,
    jobs::JobContext,
    ops::query::{apply_order, cancellable_order},
};

pub(super) fn sorted_events(
    mut events: Vec<Event>,
    labels: Option<&[String]>,
    job: &JobContext,
) -> Result<Vec<Event>, AppError> {
    let order = cancellable_order(
        events.len(),
        |left, right| {
            let left = &events[left];
            let right = &events[right];
            left.nanos.cmp(&right.nanos).then_with(|| {
                if let Some(labels) = labels {
                    labels[left.row].cmp(&labels[right.row])
                } else {
                    std::cmp::Ordering::Equal
                }
            })
        },
        || job.check_cancelled(),
    )?;
    apply_order(&mut events, order);
    Ok(events)
}

/// Compact in place, then restore result order so each source batch is read once.
pub(super) fn retain_endpoints(
    events: &mut Vec<Event>,
    needed: impl Fn(i64) -> bool,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut kept = 0;
    let mut ordered = true;
    for index in 0..events.len() {
        if index.is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        let event = events[index];
        if needed(event.nanos) {
            ordered &= kept == 0 || events[kept - 1].row < event.row;
            events[kept] = event;
            kept += 1;
        }
    }
    events.truncate(kept);
    if !ordered {
        let order = cancellable_order(
            kept,
            |a, b| events[a].row.cmp(&events[b].row),
            || job.check_cancelled(),
        )?;
        apply_order(events, order);
    }
    Ok(())
}
