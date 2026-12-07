use std::collections::{BTreeMap, BTreeSet};
use std::hash::Hash;

use bytes::Bytes;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamIdSpec {
    Auto,
    AutoSequence(u64),
    Explicit(StreamId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddError {
    Invalid,
    NotGreater,
}

impl StreamId {
    pub const ZERO: StreamId = StreamId { ms: 0, seq: 0 };

    pub fn parse(value: &[u8]) -> Option<StreamId> {
        let value = std::str::from_utf8(value).ok()?;
        let (ms, seq) = value.split_once('-')?;
        Some(StreamId {
            ms: ms.parse().ok()?,
            seq: seq.parse().ok()?,
        })
    }

    pub fn write_to(&self, out: &mut String) {
        use std::fmt::Write;
        let _ = write!(out, "{}-{}", self.ms, self.seq);
    }

    pub fn parse_spec(value: &[u8]) -> Option<StreamIdSpec> {
        if value == b"*" {
            return Some(StreamIdSpec::Auto);
        }
        if let Some(ms) = value.strip_suffix(b"-*") {
            return Some(StreamIdSpec::AutoSequence(
                std::str::from_utf8(ms).ok()?.parse().ok()?,
            ));
        }
        Some(StreamIdSpec::Explicit(StreamId::parse(value)?))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Consumer {
    pub seen_ms: u64,
    pub active_ms: u64,
    pub pel: BTreeSet<StreamId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Pending {
    pub consumer: Bytes,
    pub delivery_ms: u64,
    pub count: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Group {
    pub last_delivered: StreamId,
    pub entries_read: Option<u64>,
    pub pel: BTreeMap<StreamId, Pending>,
    pub consumers: BTreeMap<Bytes, Consumer>,
}

impl Group {
    pub fn entries_read_after_delivery(
        &self,
        count: usize,
        last_delivered: StreamId,
        entries_added: u64,
        stream_last_id: StreamId,
        max_deleted_id: StreamId,
    ) -> Option<u64> {
        if let Some(entries_read) = self.entries_read {
            Some(entries_read.saturating_add(count as u64))
        } else if self.last_delivered == StreamId::ZERO {
            Some(count as u64)
        } else if last_delivered == stream_last_id && max_deleted_id == StreamId::ZERO {
            Some(entries_added)
        } else {
            None
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Stream {
    pub entries: BTreeMap<StreamId, Box<[(Bytes, Bytes)]>>,
    pub last_id: StreamId,
    pub entries_added: u64,
    pub max_deleted_id: StreamId,
    pub groups: BTreeMap<Bytes, Group>,
}

pub type StreamFields = Box<[(Bytes, Bytes)]>;
pub type StreamEntry = (StreamId, StreamFields);
pub type StreamEntryRef<'a> = (&'a StreamId, &'a StreamFields);

impl Stream {
    pub const ENTRY_OVERHEAD: usize = 32;
    pub const PEL_OVERHEAD: usize = 48;
    pub const CONSUMER_OVERHEAD: usize = 64;
    pub const GROUP_OVERHEAD: usize = 96;

    pub fn memory_bytes(&self) -> usize {
        self.entries
            .values()
            .map(|fields| {
                16 + Self::ENTRY_OVERHEAD
                    + fields
                        .iter()
                        .map(|(field, value)| field.len() + value.len())
                        .sum::<usize>()
            })
            .sum::<usize>()
            + self
                .groups
                .iter()
                .map(|(name, group)| {
                    name.len()
                        + Self::GROUP_OVERHEAD
                        + group.pel.len() * Self::PEL_OVERHEAD
                        + group
                            .consumers
                            .keys()
                            .map(|consumer| consumer.len() + Self::CONSUMER_OVERHEAD)
                            .sum::<usize>()
                })
                .sum::<usize>()
    }

    pub fn next_id(&self, now_ms: u64) -> Option<StreamId> {
        if now_ms > self.last_id.ms {
            Some(StreamId { ms: now_ms, seq: 0 })
        } else if self.last_id.seq < u64::MAX {
            Some(StreamId {
                ms: self.last_id.ms,
                seq: self.last_id.seq + 1,
            })
        } else {
            Some(StreamId {
                ms: self.last_id.ms.checked_add(1)?,
                seq: 0,
            })
        }
    }

    pub fn next_sequence_id(&self, ms: u64) -> Option<StreamId> {
        let seq = if ms > self.last_id.ms {
            0
        } else if ms == self.last_id.ms {
            self.last_id.seq.checked_add(1)?
        } else {
            0
        };
        Some(StreamId { ms, seq })
    }

    pub fn resolve_id(&self, spec: StreamIdSpec, now_ms: u64) -> Result<StreamId, AddError> {
        let id = match spec {
            StreamIdSpec::Auto => self.next_id(now_ms).ok_or(AddError::Invalid)?,
            StreamIdSpec::AutoSequence(ms) => self.next_sequence_id(ms).ok_or(AddError::Invalid)?,
            StreamIdSpec::Explicit(id) => id,
        };
        if id <= self.last_id {
            return Err(AddError::NotGreater);
        }
        Ok(id)
    }

    pub fn add(&mut self, id: StreamId, fields: StreamFields) -> Result<(), AddError> {
        if id <= self.last_id {
            return Err(AddError::NotGreater);
        }
        self.last_id = id;
        self.entries_added = self.entries_added.saturating_add(1);
        self.entries.insert(id, fields);
        Ok(())
    }

    pub fn delete(&mut self, ids: &[StreamId]) -> usize {
        let mut removed = 0;
        for id in ids {
            if self.entries.remove(id).is_some() {
                removed += 1;
                self.max_deleted_id = self.max_deleted_id.max(*id);
                for group in self.groups.values_mut() {
                    if let Some(pending) = group.pel.remove(id) {
                        if let Some(consumer) = group.consumers.get_mut(&pending.consumer) {
                            consumer.pel.remove(id);
                        }
                    }
                }
            }
        }
        removed
    }

    pub fn pending_count(&self) -> usize {
        self.groups.values().map(|group| group.pel.len()).sum()
    }

    pub fn first_id(&self) -> StreamId {
        self.entries
            .first_key_value()
            .map_or(StreamId::ZERO, |(id, _)| *id)
    }

    pub fn range(
        &self,
        min: Option<(StreamId, bool)>,
        max: Option<(StreamId, bool)>,
        reverse: bool,
        count: Option<usize>,
    ) -> Vec<StreamEntry> {
        let within = |id: &StreamId| {
            min.map_or(
                true,
                |(bound, exclusive)| {
                    if exclusive {
                        *id > bound
                    } else {
                        *id >= bound
                    }
                },
            ) && max.map_or(
                true,
                |(bound, exclusive)| {
                    if exclusive {
                        *id < bound
                    } else {
                        *id <= bound
                    }
                },
            )
        };
        let iter: Box<dyn Iterator<Item = StreamEntryRef<'_>> + '_> = if reverse {
            Box::new(self.entries.iter().rev())
        } else {
            Box::new(self.entries.iter())
        };
        iter.filter(|(id, _)| within(id))
            .take(count.unwrap_or(usize::MAX))
            .map(|(id, fields)| (*id, fields.clone()))
            .collect()
    }

    pub fn trim_maxlen(&self, max_len: usize, limit: Option<usize>) -> Vec<StreamId> {
        let excess = self.entries.len().saturating_sub(max_len);
        self.entries
            .keys()
            .take(excess.min(limit.unwrap_or(usize::MAX)))
            .copied()
            .collect()
    }

    pub fn trim_minid(&self, min_id: StreamId, limit: Option<usize>) -> Vec<StreamId> {
        self.entries
            .keys()
            .take_while(|id| **id < min_id)
            .take(limit.unwrap_or(usize::MAX))
            .copied()
            .collect()
    }

    pub fn pel_is_partitioned(&self) -> bool {
        self.groups.values().all(|group| {
            let mut seen = BTreeSet::new();
            for (id, pending) in &group.pel {
                if !group
                    .consumers
                    .get(&pending.consumer)
                    .is_some_and(|consumer| consumer.pel.contains(id))
                    || !seen.insert(*id)
                {
                    return false;
                }
            }
            group
                .consumers
                .values()
                .all(|consumer| consumer.pel.iter().all(|id| group.pel.contains_key(id)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(value: &str) -> Bytes {
        Bytes::copy_from_slice(value.as_bytes())
    }

    #[test]
    fn ids_are_ordered_and_generated_monotonically() {
        let mut stream = Stream::default();
        assert_eq!(stream.next_id(10), Some(StreamId { ms: 10, seq: 0 }));
        stream
            .add(StreamId { ms: 10, seq: 4 }, Box::default())
            .unwrap();
        assert_eq!(stream.next_id(9), Some(StreamId { ms: 10, seq: 5 }));
        assert_eq!(StreamId::parse(b"12-3"), Some(StreamId { ms: 12, seq: 3 }));
        assert_eq!(StreamId::parse(b"12"), None);
    }

    #[test]
    fn deleting_last_entry_keeps_stream_and_cleans_pending_owners() {
        let id = StreamId { ms: 1, seq: 0 };
        let mut stream = Stream::default();
        stream.add(id, Box::default()).unwrap();
        let mut group = Group::default();
        group.pel.insert(
            id,
            Pending {
                consumer: b("worker"),
                delivery_ms: 7,
                count: 1,
            },
        );
        group.consumers.insert(
            b("worker"),
            Consumer {
                seen_ms: 5,
                active_ms: 7,
                pel: BTreeSet::from([id]),
            },
        );
        stream.groups.insert(b("group"), group);

        assert_eq!(stream.delete(&[id]), 1);
        assert!(stream.entries.is_empty());
        assert_eq!(stream.groups[&b("group")].pel.len(), 0);
        assert!(stream.pel_is_partitioned());
        assert_eq!(stream.max_deleted_id, id);
    }

    #[test]
    fn range_and_limited_trims_preserve_monotonic_stream_metadata() {
        let mut stream = Stream::default();
        for ms in 1..=4 {
            stream
                .add(
                    StreamId { ms, seq: 0 },
                    vec![(b("f"), b("v"))].into_boxed_slice(),
                )
                .unwrap();
        }
        assert_eq!(
            stream
                .range(
                    Some((StreamId { ms: 2, seq: 0 }, false)),
                    Some((StreamId { ms: 4, seq: 0 }, false)),
                    true,
                    Some(2),
                )
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            vec![StreamId { ms: 4, seq: 0 }, StreamId { ms: 3, seq: 0 }]
        );
        let deleted = stream.trim_maxlen(2, Some(1));
        assert_eq!(deleted, vec![StreamId { ms: 1, seq: 0 }]);
        assert_eq!(stream.delete(&deleted), 1);
        assert_eq!(
            stream.trim_minid(StreamId { ms: 4, seq: 0 }, None),
            vec![StreamId { ms: 2, seq: 0 }, StreamId { ms: 3, seq: 0 }]
        );
        assert_eq!(stream.last_id, StreamId { ms: 4, seq: 0 });
        assert_eq!(stream.entries_added, 4);
        assert_eq!(stream.max_deleted_id, StreamId { ms: 1, seq: 0 });
    }
}
