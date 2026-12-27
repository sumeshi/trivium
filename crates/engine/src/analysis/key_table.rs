use std::{collections::HashMap, hash::Hash, mem::size_of};

pub(crate) const ALLOCATION_OVERHEAD: usize = 32;

fn buckets<K, V>(table: &HashMap<K, V>) -> usize {
    // These maps only insert. SwissTable's usable capacity (3, 7, 14, 28, ...)
    // rounds up to the number of allocated buckets.
    match table.capacity() {
        0 => 0,
        capacity => capacity.next_power_of_two(),
    }
}

fn bytes_for<K, V>(buckets: usize) -> usize {
    if buckets == 0 {
        return 0;
    }
    buckets
        .saturating_mul(size_of::<(K, V)>() + 1)
        .saturating_add(16 + ALLOCATION_OVERHEAD)
}

pub(super) fn table_bytes<K, V>(table: &HashMap<K, V>) -> usize {
    bytes_for::<K, V>(buckets(table))
}

// Charge the rehash peak even after growth so key order cannot change admission.
fn peak_bytes<K, V>(target: usize) -> usize {
    let previous = if target > 4 { target / 2 } else { 0 };
    bytes_for::<K, V>(previous).saturating_add(bytes_for::<K, V>(target))
}

pub(crate) fn table_peak_bytes<K, V>(table: &HashMap<K, V>) -> usize {
    peak_bytes::<K, V>(buckets(table))
}

pub(crate) fn reserve_entry<K: Hash + Eq, V>(
    table: &mut HashMap<K, V>,
    available: usize,
) -> Result<(), ()> {
    let grow = table.len() == table.capacity();
    let mut target = buckets(table);
    if grow {
        target = target.saturating_mul(2).max(4);
    }
    if peak_bytes::<K, V>(target) > available {
        return Err(());
    }
    if grow {
        table.try_reserve(1).map_err(|_| ())?;
        if buckets(table) > target {
            return Err(());
        }
    }
    Ok(())
}
