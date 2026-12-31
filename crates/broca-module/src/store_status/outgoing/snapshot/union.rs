use super::{CheckpointError, DigestBytes, Group, Snapshot};
use std::cmp::Ordering;
use std::sync::Arc;

impl Snapshot {
    /// Keep all receipts from this predecessor and `current` under `current`'s exchange
    /// identity. The caller must establish that these are consecutive verified exchanges
    /// for the same root. An identity cannot be used for both inputs.
    pub fn union(&self, current: &Self) -> Result<Self, CheckpointError> {
        if self.exchange == current.exchange {
            return Err(CheckpointError::ReusedExchange);
        }
        let mut groups = reserved_sum(self.groups.len(), current.groups.len())?;
        let mut old = self.groups.iter().peekable();
        let mut new = current.groups.iter().peekable();
        loop {
            let group = match (old.peek(), new.peek()) {
                (Some(a), Some(b)) if a.key == b.key => {
                    let a = old.next().unwrap();
                    let b = new.next().unwrap();
                    let entries = if a.entries == b.entries {
                        Arc::clone(&a.entries)
                    } else {
                        Arc::new(merge(&a.entries, &b.entries)?)
                    };
                    Group::new(a.key, entries)
                }
                (Some(a), Some(b)) if a.key < b.key => share(old.next().unwrap()),
                (_, Some(_)) => share(new.next().unwrap()),
                (Some(_), None) => share(old.next().unwrap()),
                (None, None) => break,
            };
            groups.push(group);
        }
        let mut combined = Self::from_groups(current.exchange, groups);
        combined.unknown_addresses = merge(&self.unknown_addresses, &current.unknown_addresses)?;
        Ok(combined)
    }
}

fn share(group: &Group) -> Group {
    Group::new(group.key, Arc::clone(&group.entries))
}

fn reserved_sum<T>(left: usize, right: usize) -> Result<Vec<T>, CheckpointError> {
    let capacity = left.checked_add(right).ok_or(CheckpointError::Length)?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(capacity)
        .map_err(|_| CheckpointError::Allocation)?;
    Ok(result)
}

fn merge(
    mut old: &[DigestBytes],
    mut new: &[DigestBytes],
) -> Result<Vec<DigestBytes>, CheckpointError> {
    let mut entries = reserved_sum(old.len(), new.len())?;
    while let (Some((a, old_tail)), Some((b, new_tail))) = (old.split_first(), new.split_first()) {
        match a.cmp(b) {
            Ordering::Less => {
                entries.push(*a);
                old = old_tail;
            }
            Ordering::Equal => {
                entries.push(*a);
                old = old_tail;
                new = new_tail;
            }
            Ordering::Greater => {
                entries.push(*b);
                new = new_tail;
            }
        }
    }
    entries.extend_from_slice(old);
    entries.extend_from_slice(new);
    Ok(entries)
}
