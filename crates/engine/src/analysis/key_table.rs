use std::{collections::HashMap, hash::Hash, mem::size_of};

pub(super) const ALLOCATION_OVERHEAD: usize = 32;

fn bytes_for<K, V>(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    // Capacity counts usable slots. Allow two buckets per slot, control bytes and padding.
    capacity
        .saturating_mul(2)
        .saturating_mul(size_of::<(K, V)>() + 1)
        .saturating_add(16 + ALLOCATION_OVERHEAD)
}

pub(super) fn table_bytes<K, V>(table: &HashMap<K, V>) -> usize {
    bytes_for::<K, V>(table.capacity())
}

pub(super) fn reserve_entry<K: Hash + Eq, V>(
    table: &mut HashMap<K, V>,
    available: usize,
) -> Result<(), ()> {
    if table.len() == table.capacity() {
        // Old and new tables coexist during rehash.
        let next = table.capacity().saturating_add(1).saturating_mul(2).max(3);
        if table_bytes(table).saturating_add(bytes_for::<K, V>(next)) > available {
            return Err(());
        }
        table.try_reserve(1).map_err(|_| ())?;
    }
    (table_bytes(table) <= available).then_some(()).ok_or(())
}
