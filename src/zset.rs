use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fmt::{self, Write as _};
use std::hash::BuildHasher;

use bytes::Bytes;

const MAX_LEVEL: usize = 32;
const INLINE_LEVELS: usize = 4;

#[derive(Clone, Copy, Debug, Default)]
struct Link {
    next: Option<u32>,
    span: u32,
}

#[derive(Clone, Debug)]
struct Node {
    score: f64,
    member: Bytes,
    prev: Option<u32>,
    height: u8,
    links: [Link; INLINE_LEVELS],
    higher_links: Vec<Link>,
}

impl Node {
    fn header() -> Self {
        Self {
            score: 0.0,
            member: Bytes::new(),
            prev: None,
            height: MAX_LEVEL as u8,
            links: [Link::default(); INLINE_LEVELS],
            higher_links: vec![Link::default(); MAX_LEVEL - INLINE_LEVELS],
        }
    }

    fn new(score: f64, member: Bytes, level: usize) -> Self {
        Self {
            score,
            member,
            prev: None,
            height: level as u8,
            links: [Link::default(); INLINE_LEVELS],
            higher_links: vec![Link::default(); level.saturating_sub(INLINE_LEVELS)],
        }
    }

    fn link(&self, level: usize) -> Link {
        debug_assert!(level < self.height as usize);
        if level < INLINE_LEVELS {
            self.links[level]
        } else {
            self.higher_links[level - INLINE_LEVELS]
        }
    }

    fn link_mut(&mut self, level: usize) -> &mut Link {
        debug_assert!(level < self.height as usize);
        if level < INLINE_LEVELS {
            &mut self.links[level]
        } else {
            &mut self.higher_links[level - INLINE_LEVELS]
        }
    }
}

#[derive(Clone, Debug)]
struct SkipList {
    nodes: Vec<Option<Node>>,
    free: Vec<u32>,
    level: usize,
    len: u32,
    tail: Option<u32>,
    rng: u64,
}

impl SkipList {
    fn new(seed: u64) -> Self {
        Self {
            nodes: vec![Some(Node::header())],
            free: Vec::new(),
            level: 1,
            len: 0,
            tail: None,
            rng: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    fn node(&self, index: u32) -> &Node {
        self.nodes[index as usize]
            .as_ref()
            .expect("skiplist link points to a live arena node")
    }

    fn node_mut(&mut self, index: u32) -> &mut Node {
        self.nodes[index as usize]
            .as_mut()
            .expect("skiplist link points to a live arena node")
    }

    fn compare_node(&self, index: u32, score: f64, member: &[u8]) -> Ordering {
        self.node(index)
            .score
            .total_cmp(&score)
            .then_with(|| self.node(index).member.as_ref().cmp(member))
    }

    fn predecessors(&self, score: f64, member: &[u8]) -> ([u32; MAX_LEVEL], [u32; MAX_LEVEL]) {
        let mut update = [0; MAX_LEVEL];
        let mut rank = [0; MAX_LEVEL];
        let mut current = 0;
        for level in (0..self.level).rev() {
            rank[level] = if level == self.level - 1 {
                0
            } else {
                rank[level + 1]
            };
            loop {
                let link = self.node(current).link(level);
                let Some(next) = link.next else { break };
                if self.compare_node(next, score, member) != Ordering::Less {
                    break;
                }
                rank[level] += link.span;
                current = next;
            }
            update[level] = current;
        }
        (update, rank)
    }

    fn next_random(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }

    fn random_level(&mut self) -> usize {
        let mut level = 1;
        while level < MAX_LEVEL && self.next_random() & 3 == 0 {
            level += 1;
        }
        level
    }

    fn allocate(&mut self, node: Node) -> u32 {
        if let Some(index) = self.free.pop() {
            self.nodes[index as usize] = Some(node);
            index
        } else {
            let index =
                u32::try_from(self.nodes.len()).expect("skiplist arena exceeds u32::MAX nodes");
            self.nodes.push(Some(node));
            index
        }
    }

    fn insert(&mut self, score: f64, member: Bytes) {
        let (mut update, mut rank) = self.predecessors(score, &member);
        let level = self.random_level();
        if level > self.level {
            for i in self.level..level {
                rank[i] = 0;
                update[i] = 0;
                self.node_mut(0).link_mut(i).span = self.len;
            }
            self.level = level;
        }

        let index = self.allocate(Node::new(score, member, level));
        let predecessor = update[0];
        let successor = self.node(predecessor).link(0).next;
        self.node_mut(index).prev = (predecessor != 0).then_some(predecessor);
        if let Some(successor) = successor {
            self.node_mut(successor).prev = Some(index);
        } else {
            self.tail = Some(index);
        }
        for i in 0..level {
            let previous = self.node(update[i]).link(i);
            let distance = rank[0] - rank[i];
            *self.node_mut(index).link_mut(i) = Link {
                next: previous.next,
                span: previous.span - distance,
            };
            *self.node_mut(update[i]).link_mut(i) = Link {
                next: Some(index),
                span: distance + 1,
            };
        }
        for (i, predecessor) in update.iter().enumerate().take(self.level).skip(level) {
            self.node_mut(*predecessor).link_mut(i).span += 1;
        }
        self.len += 1;
    }

    fn append_sorted(
        &mut self,
        score: f64,
        member: Bytes,
        last_at_level: &mut [u32; MAX_LEVEL],
        last_rank: &mut [u32; MAX_LEVEL],
    ) {
        let old_len = self.len;
        let level = self.random_level();
        if level > self.level {
            for new_level in self.level..level {
                self.node_mut(0).link_mut(new_level).span = old_len;
            }
            self.level = level;
        }
        let index = self.allocate(Node::new(score, member, level));
        let new_rank = old_len + 1;
        self.node_mut(index).prev = self.tail;
        for current_level in 0..level {
            let previous = last_at_level[current_level];
            self.node_mut(previous).link_mut(current_level).next = Some(index);
            self.node_mut(previous).link_mut(current_level).span =
                new_rank - last_rank[current_level];
            last_at_level[current_level] = index;
            last_rank[current_level] = new_rank;
        }
        for (current_level, &last_node) in last_at_level
            .iter()
            .enumerate()
            .take(self.level)
            .skip(level)
        {
            self.node_mut(last_node).link_mut(current_level).span += 1;
        }
        self.tail = Some(index);
        self.len += 1;
    }

    fn remove(&mut self, score: f64, member: &[u8]) -> bool {
        let (update, _) = self.predecessors(score, member);
        let Some(target) = self.node(update[0]).link(0).next else {
            return false;
        };
        if self.compare_node(target, score, member) != Ordering::Equal {
            return false;
        }

        self.remove_node(target, &update);
        true
    }

    fn remove_node(&mut self, target: u32, update: &[u32; MAX_LEVEL]) {
        let predecessor = update[0];
        let successor = self.node(target).link(0).next;
        if let Some(successor) = successor {
            self.node_mut(successor).prev = (predecessor != 0).then_some(predecessor);
        } else {
            self.tail = (predecessor != 0).then_some(predecessor);
        }
        for (i, predecessor) in update.iter().enumerate().take(self.level) {
            let previous = self.node(*predecessor).link(i);
            if previous.next == Some(target) {
                let removed = self.node(target).link(i);
                *self.node_mut(*predecessor).link_mut(i) = Link {
                    next: removed.next,
                    span: previous.span + removed.span - 1,
                };
            } else {
                self.node_mut(*predecessor).link_mut(i).span -= 1;
            }
        }
        self.nodes[target as usize] = None;
        self.free.push(target);
        self.len -= 1;
        while self.level > 1 && self.node(0).link(self.level - 1).next.is_none() {
            self.level -= 1;
        }
    }

    fn rank(&self, score: f64, member: &[u8]) -> Option<u32> {
        let (update, rank) = self.predecessors(score, member);
        let next = self.node(update[0]).link(0).next?;
        (self.compare_node(next, score, member) == Ordering::Equal).then_some(rank[0])
    }

    fn node_at(&self, rank: u32) -> Option<u32> {
        if rank >= self.len {
            return None;
        }
        let mut traversed = 0;
        let mut current = 0;
        for level in (0..self.level).rev() {
            loop {
                let link = self.node(current).link(level);
                let Some(next) = link.next else { break };
                if traversed + link.span > rank {
                    break;
                }
                traversed += link.span;
                current = next;
            }
        }
        self.node(current).link(0).next
    }

    fn at(&self, rank: u32) -> Option<(Bytes, f64)> {
        let target = self.node_at(rank)?;
        let node = self.node(target);
        Some((node.member.clone(), node.score))
    }

    fn first_score_at_least(&self, score: f64, exclusive: bool) -> Option<u32> {
        let mut current = 0;
        for level in (0..self.level).rev() {
            while let Some(next) = self.node(current).link(level).next {
                let cmp = self.node(next).score.total_cmp(&score);
                if cmp == Ordering::Less || (exclusive && cmp == Ordering::Equal) {
                    current = next;
                } else {
                    break;
                }
            }
        }
        self.node(current).link(0).next
    }

    fn last_score_at_most(&self, score: f64, exclusive: bool) -> Option<u32> {
        let mut current = 0;
        for level in (0..self.level).rev() {
            while let Some(next) = self.node(current).link(level).next {
                let cmp = self.node(next).score.total_cmp(&score);
                if cmp == Ordering::Less || (!exclusive && cmp == Ordering::Equal) {
                    current = next;
                } else {
                    break;
                }
            }
        }
        (current != 0).then_some(current)
    }

    fn ordered(&self) -> Vec<(Bytes, f64)> {
        let mut values = Vec::with_capacity(self.len as usize);
        let mut next = self.node(0).link(0).next;
        while let Some(index) = next {
            let node = self.node(index);
            values.push((node.member.clone(), node.score));
            next = node.link(0).next;
        }
        values
    }

    fn ordered_reverse(&self) -> Vec<(Bytes, f64)> {
        let mut values = Vec::with_capacity(self.len as usize);
        let mut current = self.tail;
        while let Some(index) = current {
            let node = self.node(index);
            values.push((node.member.clone(), node.score));
            current = node.prev;
        }
        values
    }

    fn debug_check(&self, dict: &HashMap<Bytes, f64>) -> Result<(), String> {
        if self.len as usize != dict.len() {
            return Err(format!(
                "length mismatch: skiplist {}, dictionary {}",
                self.len,
                dict.len()
            ));
        }
        let mut rank_by_node = HashMap::with_capacity(self.len as usize + 1);
        rank_by_node.insert(0, 0u32);
        let mut seen = HashMap::with_capacity(self.len as usize);
        let mut current = self.node(0).link(0).next;
        let mut previous = 0;
        let mut rank = 0u32;
        while let Some(index) = current {
            let node = self.node(index);
            if previous != 0
                && self.compare_node(previous, node.score, &node.member) != Ordering::Less
            {
                return Err("level-zero order is not strictly increasing".into());
            }
            if node.prev != (previous != 0).then_some(previous) {
                return Err("backward link does not match level-zero order".into());
            }
            rank += 1;
            rank_by_node.insert(index, rank);
            if seen
                .insert(node.member.clone(), node.score.to_bits())
                .is_some()
            {
                return Err("duplicate member in skiplist".into());
            }
            current = node.link(0).next;
            previous = index;
        }
        if rank != self.len {
            return Err(format!("level-zero count {}, length {}", rank, self.len));
        }
        if self.tail != (previous != 0).then_some(previous) {
            return Err("tail does not match level-zero order".into());
        }
        for (member, score) in dict {
            if seen.get(member) != Some(&score.to_bits()) {
                return Err("dictionary and skiplist disagree".into());
            }
        }
        for level in 0..self.level {
            let mut current = 0;
            loop {
                let node = self.node(current);
                if level >= node.height as usize {
                    break;
                }
                let link = node.link(level);
                let source_rank = *rank_by_node
                    .get(&current)
                    .ok_or_else(|| "link source missing from level zero".to_string())?;
                let expected_span = match link.next {
                    Some(next) => {
                        let target_rank = *rank_by_node
                            .get(&next)
                            .ok_or_else(|| "link target missing from level zero".to_string())?;
                        target_rank - source_rank
                    }
                    None => self.len - source_rank,
                };
                if link.span != expected_span {
                    return Err(format!(
                        "span mismatch at node {current}, level {level}: {} != {expected_span}",
                        link.span
                    ));
                }
                let Some(next) = link.next else { break };
                if self.node(next).height as usize <= level {
                    return Err("link points to a node without this level".into());
                }
                if current != 0
                    && self.compare_node(current, self.node(next).score, &self.node(next).member)
                        != Ordering::Less
                {
                    return Err("level order is not strictly increasing".into());
                }
                current = next;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct ZSet {
    dict: HashMap<Bytes, f64>,
    list: SkipList,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ZAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
    pub incr: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct ZAddResult {
    pub added: usize,
    pub changed: usize,
    pub incremented: Option<f64>,
}

impl Default for ZSet {
    fn default() -> Self {
        Self::new()
    }
}

impl ZSet {
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    fn with_capacity(capacity: usize) -> Self {
        static SEED: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0x6a09_e667_f3bc_c909);
        let random_state = std::collections::hash_map::RandomState::new();
        let seed = SEED.fetch_add(0x9e37_79b9_7f4a_7c15, std::sync::atomic::Ordering::Relaxed);
        Self {
            dict: HashMap::with_capacity(capacity),
            list: SkipList::new(random_state.hash_one(seed)),
        }
    }

    pub(crate) fn from_sorted(values: Vec<(Bytes, f64)>) -> Self {
        let mut zset = Self::with_capacity(values.len());
        let mut last_at_level = [0; MAX_LEVEL];
        let mut last_rank = [0; MAX_LEVEL];
        for (member, score) in values {
            let score = normalize_score(score);
            debug_assert!(zset.list.tail.map_or(true, |tail| {
                zset.list.compare_node(tail, score, &member) == Ordering::Less
            }));
            assert!(
                zset.dict.insert(member.clone(), score).is_none(),
                "sorted zset values must contain unique members"
            );
            zset.list
                .append_sorted(score, member, &mut last_at_level, &mut last_rank);
        }
        zset
    }

    pub fn len(&self) -> usize {
        self.dict.len()
    }

    pub fn is_empty(&self) -> bool {
        self.dict.is_empty()
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.dict.get(member).copied()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&Bytes, f64)> {
        self.dict.iter().map(|(member, score)| (member, *score))
    }

    pub fn insert(&mut self, score: f64, member: Bytes) -> Option<f64> {
        let score = normalize_score(score);
        match self.dict.entry(member) {
            Entry::Vacant(entry) => {
                self.list.insert(score, entry.key().clone());
                entry.insert(score);
                None
            }
            Entry::Occupied(mut entry) => {
                let old_score = *entry.get();
                if old_score.to_bits() != score.to_bits() {
                    Self::update_score_in_list(&mut self.list, score, entry.key(), old_score);
                    *entry.get_mut() = score;
                }
                Some(old_score)
            }
        }
    }

    pub fn remove(&mut self, score: f64, member: &[u8]) -> bool {
        let score = normalize_score(score);
        if self
            .dict
            .get(member)
            .map_or(true, |stored| stored.to_bits() != score.to_bits())
        {
            return false;
        }
        self.remove_member(member).is_some()
    }

    pub fn remove_member(&mut self, member: &[u8]) -> Option<f64> {
        let score = self.dict.remove(member)?;
        assert!(
            self.list.remove(score, member),
            "dictionary and skiplist disagree"
        );
        Some(score)
    }

    pub fn update_score(&mut self, score: f64, member: &[u8]) -> Option<f64> {
        let score = normalize_score(score);
        let old_score = self.dict.get(member).copied()?;
        if old_score.to_bits() == score.to_bits() {
            return Some(old_score);
        }
        Self::update_score_in_list(&mut self.list, score, member, old_score);
        *self
            .dict
            .get_mut(member)
            .expect("dictionary and skiplist disagree") = score;
        Some(old_score)
    }

    fn update_score_in_list(list: &mut SkipList, score: f64, member: &[u8], old_score: f64) {
        let (update, _) = list.predecessors(old_score, member);
        let index = list
            .node(update[0])
            .link(0)
            .next
            .expect("dictionary and skiplist disagree");
        assert_eq!(
            list.compare_node(index, old_score, member),
            Ordering::Equal,
            "dictionary and skiplist disagree"
        );
        let predecessor_ok = list.node(index).prev.map_or(true, |predecessor| {
            list.compare_node(predecessor, score, member) == Ordering::Less
        });
        let successor_ok = list.node(index).link(0).next.map_or(true, |successor| {
            list.compare_node(successor, score, member) == Ordering::Greater
        });
        if predecessor_ok && successor_ok {
            list.node_mut(index).score = score;
        } else {
            let member_bytes = list.node(index).member.clone();
            list.remove_node(index, &update);
            list.insert(score, member_bytes);
        }
    }

    pub fn rank(&self, member: &[u8]) -> Option<u32> {
        let score = self.score(member)?;
        self.list.rank(score, member)
    }

    pub fn by_rank(&self, rank: u32) -> Option<(Bytes, f64)> {
        self.list.at(rank)
    }

    pub fn first_in_score_range(
        &self,
        min: f64,
        min_exclusive: bool,
        max: f64,
        max_exclusive: bool,
    ) -> Option<(Bytes, f64)> {
        let index = self
            .list
            .first_score_at_least(normalize_score(min), min_exclusive)?;
        let node = self.list.node(index);
        let max_cmp = node.score.total_cmp(&normalize_score(max));
        if max_cmp == Ordering::Greater || (max_exclusive && max_cmp == Ordering::Equal) {
            None
        } else {
            Some((node.member.clone(), node.score))
        }
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "The score bounds, direction, and pagination options form one range operation."
    )]
    pub fn score_range(
        &self,
        min: f64,
        min_exclusive: bool,
        max: f64,
        max_exclusive: bool,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Vec<(Bytes, f64)> {
        let min = normalize_score(min);
        let max = normalize_score(max);
        if min.total_cmp(&max) == Ordering::Greater || limit == Some(0) {
            return Vec::new();
        }
        let mut current = if reverse {
            self.list.last_score_at_most(max, max_exclusive)
        } else {
            self.list.first_score_at_least(min, min_exclusive)
        };
        let mut skipped = 0;
        let mut values = Vec::with_capacity(limit.unwrap_or(0).min(1024));
        while let Some(index) = current {
            let node = self.list.node(index);
            let min_cmp = node.score.total_cmp(&min);
            let max_cmp = node.score.total_cmp(&max);
            let within_min =
                min_cmp == Ordering::Greater || (!min_exclusive && min_cmp == Ordering::Equal);
            let within_max =
                max_cmp == Ordering::Less || (!max_exclusive && max_cmp == Ordering::Equal);
            if !within_min || !within_max {
                break;
            }
            if skipped < offset {
                skipped += 1;
            } else {
                values.push((node.member.clone(), node.score));
                if limit.is_some_and(|count| values.len() >= count) {
                    break;
                }
            }
            current = if reverse {
                node.prev
            } else {
                node.link(0).next
            };
        }
        values
    }

    pub fn lex_range(
        &self,
        min: Option<(&[u8], bool)>,
        max: Option<(&[u8], bool)>,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Vec<(Bytes, f64)> {
        let mut values: Vec<_> = self
            .dict
            .iter()
            .filter(|(member, _)| {
                let above_min = min.map_or(true, |(bound, exclusive)| {
                    member.as_ref() > bound || (!exclusive && member.as_ref() == bound)
                });
                let below_max = max.map_or(true, |(bound, exclusive)| {
                    member.as_ref() < bound || (!exclusive && member.as_ref() == bound)
                });
                above_min && below_max
            })
            .map(|(member, score)| (member.clone(), *score))
            .collect();
        values.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if reverse {
            values.reverse();
        }
        let start = offset.min(values.len());
        let end = limit
            .map(|count| start.saturating_add(count).min(values.len()))
            .unwrap_or(values.len());
        values[start..end].to_vec()
    }

    pub fn first_in_lex_range(
        &self,
        min: Option<(&[u8], bool)>,
        max: Option<(&[u8], bool)>,
    ) -> Option<(Bytes, f64)> {
        self.lex_range(min, max, false, 0, Some(1))
            .into_iter()
            .next()
    }

    pub fn range_by_rank(
        &self,
        start: u32,
        stop: u32,
        reverse: bool,
        offset: usize,
        limit: Option<usize>,
    ) -> Vec<(Bytes, f64)> {
        if start > stop || start >= self.list.len {
            return Vec::new();
        }
        let stop = stop.min(self.list.len - 1);
        let range_len = (stop - start + 1) as usize;
        let offset = offset.min(range_len);
        let end = limit
            .map(|count| offset.saturating_add(count).min(range_len))
            .unwrap_or(range_len);
        if offset >= end {
            return Vec::new();
        }
        let first_rank = if reverse {
            stop - offset as u32
        } else {
            start + offset as u32
        };
        let mut current = self.list.node_at(first_rank);
        let mut values = Vec::with_capacity(end - offset);
        for _ in 0..end - offset {
            let Some(index) = current else { break };
            let node = self.list.node(index);
            values.push((node.member.clone(), node.score));
            current = if reverse {
                node.prev
            } else {
                node.link(0).next
            };
        }
        values
    }

    pub fn ordered(&self) -> Vec<(Bytes, f64)> {
        self.list.ordered()
    }

    pub fn ordered_reverse(&self) -> Vec<(Bytes, f64)> {
        self.list.ordered_reverse()
    }

    pub fn memory_bytes(&self, overhead: usize) -> usize {
        self.dict.keys().map(|member| member.len() + overhead).sum()
    }

    pub fn pop_min(&mut self) -> Option<(Bytes, f64)> {
        let (member, score) = self.list.at(0)?;
        self.remove_member(&member).map(|_| (member, score))
    }

    pub fn pop_max(&mut self) -> Option<(Bytes, f64)> {
        let (member, score) = self.list.at(self.list.len.checked_sub(1)?)?;
        self.remove_member(&member).map(|_| (member, score))
    }

    pub fn debug_check(&self) -> Result<(), String> {
        self.list.debug_check(&self.dict)
    }
}

impl PartialEq for ZSet {
    fn eq(&self, other: &Self) -> bool {
        self.dict.len() == other.dict.len()
            && self.dict.iter().all(|(member, score)| {
                other
                    .dict
                    .get(member)
                    .is_some_and(|other_score| other_score.to_bits() == score.to_bits())
            })
    }
}

impl Eq for ZSet {}

pub fn normalize_score(score: f64) -> f64 {
    if score == 0.0 {
        0.0
    } else {
        score
    }
}

pub fn parse_score(value: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(value).ok()?;
    let score = if text.eq_ignore_ascii_case("inf") || text.eq_ignore_ascii_case("+inf") {
        f64::INFINITY
    } else if text.eq_ignore_ascii_case("-inf") {
        f64::NEG_INFINITY
    } else {
        text.parse::<f64>().ok()?
    };
    (!score.is_nan()).then(|| normalize_score(score))
}

pub fn cmp_key(
    left_score: f64,
    left_member: &[u8],
    right_score: f64,
    right_member: &[u8],
) -> Ordering {
    left_score
        .total_cmp(&right_score)
        .then_with(|| left_member.cmp(right_member))
}

struct RawScore {
    bytes: [u8; 400],
    len: usize,
}

impl RawScore {
    fn new() -> Self {
        Self {
            bytes: [0; 400],
            len: 0,
        }
    }

    fn clear(&mut self) {
        self.len = 0;
    }

    fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

impl fmt::Write for RawScore {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let end = self.len.checked_add(value.len()).ok_or(fmt::Error)?;
        let Some(target) = self.bytes.get_mut(self.len..end) else {
            return Err(fmt::Error);
        };
        target.copy_from_slice(value.as_bytes());
        self.len = end;
        Ok(())
    }
}

pub struct ScoreFormatter {
    raw: RawScore,
    digits: [u8; 400],
    output: [u8; 32],
    output_len: usize,
}

impl ScoreFormatter {
    pub fn new() -> Self {
        Self {
            raw: RawScore::new(),
            digits: [0; 400],
            output: [0; 32],
            output_len: 0,
        }
    }

    pub fn format(&mut self, score: f64) -> &[u8] {
        self.output_len = 0;
        if score.is_nan() {
            self.push_str("nan");
            return self.output();
        }
        if score == 0.0 {
            self.push_char(b'0');
            return self.output();
        }
        if score.is_infinite() {
            self.push_str(if score.is_sign_negative() {
                "-inf"
            } else {
                "inf"
            });
            return self.output();
        }

        self.raw.clear();
        write!(&mut self.raw, "{}", score.abs())
            .expect("finite f64 formatting fits the raw score buffer");
        let raw = self.raw.as_bytes();
        let exponent_index = raw
            .iter()
            .position(|byte| matches!(*byte, b'e' | b'E'))
            .unwrap_or(raw.len());
        let exponent = if exponent_index < raw.len() {
            std::str::from_utf8(&raw[exponent_index + 1..])
                .expect("float formatting is ASCII")
                .parse::<i32>()
                .unwrap_or(0)
        } else {
            0
        };
        let mantissa = &raw[..exponent_index];
        let decimal = mantissa
            .iter()
            .position(|byte| *byte == b'.')
            .unwrap_or(mantissa.len()) as i32;
        let mut digits_len = 0;
        for byte in mantissa.iter().copied().filter(u8::is_ascii_digit) {
            self.digits[digits_len] = byte;
            digits_len += 1;
        }
        let leading = self.digits[..digits_len]
            .iter()
            .take_while(|digit| **digit == b'0')
            .count();
        self.digits.copy_within(leading..digits_len, 0);
        digits_len -= leading;
        let exponent = decimal - leading as i32 - 1 + exponent;
        while digits_len > 1 && self.digits[digits_len - 1] == b'0' {
            digits_len -= 1;
        }

        if score.is_sign_negative() {
            self.push_char(b'-');
        }
        if (-6..=18).contains(&exponent) {
            if exponent >= 0 {
                let whole = exponent as usize + 1;
                if whole >= digits_len {
                    self.push_digits(0..digits_len);
                    self.push_zeros(whole - digits_len);
                } else {
                    self.push_digits(0..whole);
                    self.push_char(b'.');
                    self.push_digits(whole..digits_len);
                }
            } else {
                self.push_str("0.");
                self.push_zeros((-exponent - 1) as usize);
                self.push_digits(0..digits_len);
            }
        } else {
            self.push_char(self.digits[0]);
            if digits_len > 1 {
                self.push_char(b'.');
                self.push_digits(1..digits_len);
            }
            self.push_char(b'e');
            if exponent >= 0 {
                self.push_char(b'+');
            }
            let mut exponent_buffer = itoa::Buffer::new();
            self.push_str(exponent_buffer.format(exponent));
        }
        self.output()
    }

    fn push_digits(&mut self, range: std::ops::Range<usize>) {
        let len = range.end - range.start;
        let end = self.output_len + len;
        self.output[self.output_len..end].copy_from_slice(&self.digits[range]);
        self.output_len = end;
    }

    fn push_str(&mut self, value: &str) {
        self.push_bytes(value.as_bytes());
    }

    fn push_bytes(&mut self, value: &[u8]) {
        let end = self.output_len + value.len();
        self.output[self.output_len..end].copy_from_slice(value);
        self.output_len = end;
    }

    fn push_char(&mut self, value: u8) {
        self.output[self.output_len] = value;
        self.output_len += 1;
    }

    fn push_zeros(&mut self, count: usize) {
        for _ in 0..count {
            self.push_char(b'0');
        }
    }

    fn output(&self) -> &[u8] {
        &self.output[..self.output_len]
    }
}

impl Default for ScoreFormatter {
    fn default() -> Self {
        Self::new()
    }
}

pub fn format_score(score: f64) -> String {
    let mut formatter = ScoreFormatter::new();
    String::from_utf8(formatter.format(score).to_vec()).expect("score formatting is ASCII")
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::collections::BTreeMap;

    use bytes::Bytes;

    use super::{format_score, normalize_score, parse_score, ZSet};

    #[derive(Clone, Copy, Debug)]
    struct OrdScore(f64);

    impl PartialEq for OrdScore {
        fn eq(&self, other: &Self) -> bool {
            self.0.total_cmp(&other.0) == Ordering::Equal
        }
    }

    impl Eq for OrdScore {}

    impl PartialOrd for OrdScore {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for OrdScore {
        fn cmp(&self, other: &Self) -> Ordering {
            self.0.total_cmp(&other.0)
        }
    }

    fn next(seed: &mut u64) -> u64 {
        let mut value = *seed;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        *seed = value;
        value
    }

    fn model_values(model: &BTreeMap<(OrdScore, Bytes), ()>) -> Vec<(Bytes, f64)> {
        model
            .keys()
            .map(|(score, member)| (member.clone(), score.0))
            .collect()
    }

    #[test]
    fn redis_74_score_format_table() {
        let cases = [
            (0.1, "0.1"),
            (1e20, "1e+20"),
            (1e18, "1000000000000000000"),
            (1e19, "1e+19"),
            (1e-6, "0.000001"),
            (1e-5, "0.00001"),
            (1e-7, "1e-7"),
            (123456789012345678f64, "123456789012345680"),
            (-0.0, "0"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
        ];
        for (score, expected) in cases {
            assert_eq!(format_score(score), expected);
        }
    }

    #[test]
    fn score_format_round_trips_random_f64_values() {
        let mut seed = 0x243f_6a88_85a3_08d3;
        for _ in 0..100_000 {
            let score = f64::from_bits(next(&mut seed));
            if score.is_nan() {
                continue;
            }
            let parsed = parse_score(format_score(score).as_bytes()).unwrap();
            assert_eq!(parsed.to_bits(), normalize_score(score).to_bits());
        }
    }

    #[test]
    fn skiplist_matches_ordered_model_for_two_thousand_random_sequences() {
        for case in 0..2_000u64 {
            let mut seed = 0x9e37_79b9_7f4a_7c15 ^ case.wrapping_mul(0xd6e8_feb8_6659_fd93);
            let mut zset = ZSet::new();
            let mut model = BTreeMap::<(OrdScore, Bytes), ()>::new();
            for operation_index in 0..200 {
                let operation = (next(&mut seed) % 7) as usize;
                let member = Bytes::from(format!("m{}", next(&mut seed) % 64));
                let debug_member = member.clone();
                let raw = (next(&mut seed) % 20_001) as i64 - 10_000;
                let score = raw as f64 / 100.0;
                match operation {
                    0 | 1 => {
                        let old = zset.insert(score, member.clone());
                        let existing = model
                            .keys()
                            .find(|(_, key)| *key == member)
                            .map(|(score, _)| score.0);
                        assert_eq!(old, existing);
                        if let Some(existing) = existing {
                            model.remove(&(OrdScore(existing), member.clone()));
                        }
                        model.insert((OrdScore(score), member), ());
                    }
                    2 => {
                        let existing = model
                            .keys()
                            .find(|(_, key)| *key == member)
                            .map(|(score, _)| score.0);
                        let remove_score = existing.unwrap_or(score);
                        assert_eq!(zset.remove(remove_score, &member), existing.is_some());
                        if let Some(existing) = existing {
                            model.remove(&(OrdScore(existing), member));
                        }
                    }
                    3 => {
                        let expected = model
                            .keys()
                            .position(|(_, key)| *key == member)
                            .map(|rank| rank as u32);
                        assert_eq!(zset.rank(&member), expected);
                    }
                    4 => {
                        let mut min = (next(&mut seed) % 20_001) as i64 - 10_000;
                        let mut max = (next(&mut seed) % 20_001) as i64 - 10_000;
                        if min > max {
                            std::mem::swap(&mut min, &mut max);
                        }
                        let min = min as f64 / 100.0;
                        let max = max as f64 / 100.0;
                        let min_exclusive = next(&mut seed) & 1 == 1;
                        let max_exclusive = next(&mut seed) & 1 == 1;
                        let reverse = next(&mut seed) & 1 == 1;
                        let offset = (next(&mut seed) % 5) as usize;
                        let limit = (next(&mut seed) % 8) as usize;
                        let mut expected: Vec<_> = model_values(&model)
                            .into_iter()
                            .filter(|(_, score)| {
                                (*score > min || (!min_exclusive && *score == min))
                                    && (*score < max || (!max_exclusive && *score == max))
                            })
                            .collect();
                        if reverse {
                            expected.reverse();
                        }
                        expected = expected.into_iter().skip(offset).take(limit).collect();
                        assert_eq!(
                            zset.score_range(
                                min,
                                min_exclusive,
                                max,
                                max_exclusive,
                                reverse,
                                offset,
                                Some(limit),
                            ),
                            expected
                        );
                    }
                    5 => {
                        let left = Bytes::from(format!("m{}", next(&mut seed) % 64));
                        let right = Bytes::from(format!("m{}", next(&mut seed) % 64));
                        let (min, max) = if left <= right {
                            (left, right)
                        } else {
                            (right, left)
                        };
                        let min_exclusive = next(&mut seed) & 1 == 1;
                        let max_exclusive = next(&mut seed) & 1 == 1;
                        let reverse = next(&mut seed) & 1 == 1;
                        let offset = (next(&mut seed) % 5) as usize;
                        let limit = (next(&mut seed) % 8) as usize;
                        let mut expected: Vec<_> = model_values(&model)
                            .into_iter()
                            .filter(|(member, _)| {
                                (member > &min || (!min_exclusive && member == &min))
                                    && (member < &max || (!max_exclusive && member == &max))
                            })
                            .collect();
                        expected.sort_unstable_by(|left, right| left.0.cmp(&right.0));
                        if reverse {
                            expected.reverse();
                        }
                        expected = expected.into_iter().skip(offset).take(limit).collect();
                        assert_eq!(
                            zset.lex_range(
                                Some((&min, min_exclusive)),
                                Some((&max, max_exclusive)),
                                reverse,
                                offset,
                                Some(limit),
                            ),
                            expected
                        );
                    }
                    _ => {
                        let values = model_values(&model);
                        let len = values.len();
                        let start = (next(&mut seed) % (len as u64 + 3)) as u32;
                        let stop = (next(&mut seed) % (len as u64 + 3)) as u32;
                        let reverse = next(&mut seed) & 1 == 1;
                        let offset = (next(&mut seed) % 5) as usize;
                        let limit = (next(&mut seed) % 8) as usize;
                        let expected = if len == 0 || start as usize >= len || start > stop {
                            Vec::new()
                        } else {
                            let mut selected =
                                values[start as usize..=stop.min(len as u32 - 1) as usize].to_vec();
                            if reverse {
                                selected.reverse();
                            }
                            selected.into_iter().skip(offset).take(limit).collect()
                        };
                        assert_eq!(
                            zset.range_by_rank(start, stop, reverse, offset, Some(limit)),
                            expected
                        );
                    }
                }
                zset.debug_check().unwrap_or_else(|error| {
                    panic!(
                        "case {case}, operation {operation_index} ({operation}), member {debug_member:?}, score {score}, ordered {:?}, model {:?}: {error}",
                        zset.ordered(),
                        model_values(&model)
                    )
                });
            }
        }
    }

    #[test]
    fn sorted_bulk_load_matches_incremental_insert_with_score_ties() {
        let values = vec![
            (Bytes::from_static(b"a-zero"), -0.0),
            (Bytes::from_static(b"b-zero"), 0.0),
            (Bytes::from_static(b"alpha"), 1.0),
            (Bytes::from_static(b"bravo"), 1.0),
            (Bytes::from_static(b"charlie"), 1.0),
            (Bytes::from_static(b"delta"), 2.0),
            (Bytes::from_static(b"echo"), 2.0),
            (Bytes::from_static(b"foxtrot"), 3.0),
        ];
        let mut incremental = ZSet::new();
        for (member, score) in &values {
            incremental.insert(*score, member.clone());
        }
        let bulk = ZSet::from_sorted(values.clone());

        assert_eq!(bulk.ordered(), incremental.ordered());
        assert_eq!(bulk.len(), incremental.len());
        for (member, score) in &values {
            assert_eq!(bulk.score(member), Some(*score));
            assert_eq!(bulk.rank(member), incremental.rank(member));
        }
        for rank in 0..values.len() as u32 {
            assert_eq!(bulk.by_rank(rank), incremental.by_rank(rank));
        }
        for (min, max, reverse, offset, limit) in [
            (1.0, 2.0, false, 0, None),
            (1.0, 2.0, true, 1, Some(2)),
            (2.0, 3.0, false, 1, Some(1)),
            (0.0, 1.0, false, 0, None),
        ] {
            assert_eq!(
                bulk.score_range(min, false, max, false, reverse, offset, limit),
                incremental.score_range(min, false, max, false, reverse, offset, limit)
            );
        }
        assert_eq!(
            bulk.range_by_rank(1, 4, false, 1, Some(2)),
            incremental.range_by_rank(1, 4, false, 1, Some(2))
        );
        assert_eq!(
            bulk.range_by_rank(0, 5, true, 1, Some(3)),
            incremental.range_by_rank(0, 5, true, 1, Some(3))
        );
        bulk.debug_check().unwrap();
        incremental.debug_check().unwrap();
    }
}
