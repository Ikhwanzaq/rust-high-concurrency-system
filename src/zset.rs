use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::BuildHasher;

use bytes::Bytes;

const MAX_LEVEL: usize = 32;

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
    links: Vec<Link>,
}

impl Node {
    fn header() -> Self {
        Self {
            score: 0.0,
            member: Bytes::new(),
            prev: None,
            links: vec![Link::default(); MAX_LEVEL],
        }
    }

    fn new(score: f64, member: Bytes, level: usize) -> Self {
        Self {
            score,
            member,
            prev: None,
            links: vec![Link::default(); level],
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
                let link = self.node(current).links[level];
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
                self.node_mut(0).links[i].span = self.len;
            }
            self.level = level;
        }

        let index = self.allocate(Node::new(score, member, level));
        let predecessor = update[0];
        let successor = self.node(predecessor).links[0].next;
        self.node_mut(index).prev = (predecessor != 0).then_some(predecessor);
        if let Some(successor) = successor {
            self.node_mut(successor).prev = Some(index);
        } else {
            self.tail = Some(index);
        }
        for i in 0..level {
            let previous = self.node(update[i]).links[i];
            let distance = rank[0] - rank[i];
            self.node_mut(index).links[i] = Link {
                next: previous.next,
                span: previous.span - distance,
            };
            self.node_mut(update[i]).links[i] = Link {
                next: Some(index),
                span: distance + 1,
            };
        }
        for (i, predecessor) in update.iter().enumerate().take(self.level).skip(level) {
            self.node_mut(*predecessor).links[i].span += 1;
        }
        self.len += 1;
    }

    fn find(&self, score: f64, member: &[u8]) -> Option<u32> {
        let (update, _) = self.predecessors(score, member);
        let next = self.node(update[0]).links[0].next?;
        (self.compare_node(next, score, member) == Ordering::Equal).then_some(next)
    }

    fn remove(&mut self, score: f64, member: &[u8]) -> bool {
        let (update, _) = self.predecessors(score, member);
        let Some(target) = self.node(update[0]).links[0].next else {
            return false;
        };
        if self.compare_node(target, score, member) != Ordering::Equal {
            return false;
        }

        let predecessor = update[0];
        let successor = self.node(target).links[0].next;
        if let Some(successor) = successor {
            self.node_mut(successor).prev = (predecessor != 0).then_some(predecessor);
        } else {
            self.tail = (predecessor != 0).then_some(predecessor);
        }
        for (i, predecessor) in update.iter().enumerate().take(self.level) {
            let previous = self.node(*predecessor).links[i];
            if previous.next == Some(target) {
                let removed = self.node(target).links[i];
                self.node_mut(*predecessor).links[i] = Link {
                    next: removed.next,
                    span: previous.span + removed.span - 1,
                };
            } else {
                self.node_mut(*predecessor).links[i].span -= 1;
            }
        }
        self.nodes[target as usize] = None;
        self.free.push(target);
        self.len -= 1;
        while self.level > 1 && self.node(0).links[self.level - 1].next.is_none() {
            self.level -= 1;
        }
        true
    }

    fn rank(&self, score: f64, member: &[u8]) -> Option<u32> {
        let (update, rank) = self.predecessors(score, member);
        let next = self.node(update[0]).links[0].next?;
        (self.compare_node(next, score, member) == Ordering::Equal).then_some(rank[0])
    }

    fn at(&self, rank: u32) -> Option<(Bytes, f64)> {
        if rank >= self.len {
            return None;
        }
        let mut traversed = 0;
        let mut current = 0;
        for level in (0..self.level).rev() {
            loop {
                let link = self.node(current).links[level];
                let Some(next) = link.next else { break };
                if traversed + link.span > rank {
                    break;
                }
                traversed += link.span;
                current = next;
            }
        }
        let target = self.node(current).links[0].next?;
        let node = self.node(target);
        Some((node.member.clone(), node.score))
    }

    fn first_score_at_least(&self, score: f64, exclusive: bool) -> Option<u32> {
        let mut current = 0;
        for level in (0..self.level).rev() {
            while let Some(next) = self.node(current).links[level].next {
                let cmp = self.node(next).score.total_cmp(&score);
                if cmp == Ordering::Less || (exclusive && cmp == Ordering::Equal) {
                    current = next;
                } else {
                    break;
                }
            }
        }
        self.node(current).links[0].next
    }

    fn ordered(&self) -> Vec<(Bytes, f64)> {
        let mut values = Vec::with_capacity(self.len as usize);
        let mut next = self.node(0).links[0].next;
        while let Some(index) = next {
            let node = self.node(index);
            values.push((node.member.clone(), node.score));
            next = node.links[0].next;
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
        let mut current = self.node(0).links[0].next;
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
            current = node.links[0].next;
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
                if level >= node.links.len() {
                    break;
                }
                let link = node.links[level];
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
                if self.node(next).links.len() <= level {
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
        static SEED: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(0x6a09_e667_f3bc_c909);
        let random_state = std::collections::hash_map::RandomState::new();
        let seed = SEED.fetch_add(0x9e37_79b9_7f4a_7c15, std::sync::atomic::Ordering::Relaxed);
        Self {
            dict: HashMap::new(),
            list: SkipList::new(random_state.hash_one(seed)),
        }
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

    pub fn insert(&mut self, score: f64, member: Bytes) -> Option<f64> {
        let score = normalize_score(score);
        if let Some(old_score) = self.dict.get(&member).copied() {
            if old_score.to_bits() == score.to_bits() {
                return Some(old_score);
            }
            self.update_score(score, &member);
            return Some(old_score);
        }
        self.list.insert(score, member.clone());
        self.dict.insert(member, score);
        None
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
        let rank = self
            .list
            .rank(old_score, member)
            .expect("dictionary and skiplist disagree");
        let predecessor_ok = rank == 0
            || self.list.at(rank - 1).is_some_and(|(prev, prev_score)| {
                cmp_key(prev_score, &prev, score, member) == Ordering::Less
            });
        let successor_ok = rank + 1 >= self.list.len
            || self.list.at(rank + 1).is_some_and(|(next, next_score)| {
                cmp_key(score, member, next_score, &next) == Ordering::Less
            });
        if predecessor_ok && successor_ok {
            let index = self
                .list
                .find(old_score, member)
                .expect("dictionary and skiplist disagree");
            self.list.node_mut(index).score = score;
        } else {
            assert!(
                self.list.remove(old_score, member),
                "dictionary and skiplist disagree"
            );
            self.list.insert(score, Bytes::copy_from_slice(member));
        }
        self.dict.insert(Bytes::copy_from_slice(member), score);
        Some(old_score)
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

    #[allow(clippy::too_many_arguments)]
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
        let values: Vec<_> = if reverse {
            self.list.ordered_reverse()
        } else {
            self.list.ordered()
        }
        .into_iter()
        .filter(|(_, score)| {
            let min_cmp = score.total_cmp(&normalize_score(min));
            let max_cmp = score.total_cmp(&normalize_score(max));
            (min_cmp == Ordering::Greater || (!min_exclusive && min_cmp == Ordering::Equal))
                && (max_cmp == Ordering::Less || (!max_exclusive && max_cmp == Ordering::Equal))
        })
        .collect();
        let start = offset.min(values.len());
        let end = limit
            .map(|count| start.saturating_add(count).min(values.len()))
            .unwrap_or(values.len());
        values[start..end].to_vec()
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
        let mut values = Vec::new();
        for rank in start..=stop.min(self.list.len - 1) {
            if let Some(value) = self.list.at(rank) {
                values.push(value);
            }
        }
        if reverse {
            values.reverse();
        }
        let start = offset.min(values.len());
        let end = limit
            .map(|count| start.saturating_add(count).min(values.len()))
            .unwrap_or(values.len());
        values[start..end].to_vec()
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

pub fn format_score(score: f64) -> String {
    if score.is_nan() {
        return "nan".into();
    }
    if score == 0.0 {
        return "0".into();
    }
    if score.is_infinite() {
        return if score.is_sign_negative() {
            "-inf".into()
        } else {
            "inf".into()
        };
    }

    let negative = score.is_sign_negative();
    let raw = score.abs().to_string();
    let (mantissa, exponent) = raw
        .split_once(['e', 'E'])
        .map(|(mantissa, exponent)| (mantissa, exponent.parse::<i32>().unwrap_or(0)))
        .unwrap_or((&raw, 0));
    let decimal = mantissa.find('.').unwrap_or(mantissa.len()) as i32;
    let mut digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let leading = digits.bytes().take_while(|digit| *digit == b'0').count();
    digits.drain(..leading);
    let exponent = decimal - leading as i32 - 1 + exponent;
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }

    let mut output = String::new();
    if negative {
        output.push('-');
    }
    if (-6..=18).contains(&exponent) {
        if exponent >= 0 {
            let whole = exponent as usize + 1;
            if whole >= digits.len() {
                output.push_str(&digits);
                output.extend(std::iter::repeat('0').take(whole - digits.len()));
            } else {
                output.push_str(&digits[..whole]);
                output.push('.');
                output.push_str(&digits[whole..]);
            }
        } else {
            output.push_str("0.");
            output.extend(std::iter::repeat('0').take((-exponent - 1) as usize));
            output.push_str(&digits);
        }
    } else {
        output.push(digits.as_bytes()[0] as char);
        if digits.len() > 1 {
            output.push('.');
            output.push_str(&digits[1..]);
        }
        output.push('e');
        if exponent >= 0 {
            output.push('+');
        }
        output.push_str(&exponent.to_string());
    }
    output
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
}
