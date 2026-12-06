use std::hint::black_box;
use std::time::{Duration, Instant};

use bytes::Bytes;
use rhcs::zset::ZSet;

const INSERTS: usize = 10_000;
const BATCH: usize = 100;
const TRIALS: usize = 3;
const SIZES: [usize; 3] = [1_000, 100_000, 1_000_000];

fn score(index: u64) -> f64 {
    let mut value = index.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^= value >> 31;
    (value >> 11) as f64 / ((1u64 << 53) as f64)
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn main() {
    let max_size = SIZES[SIZES.len() - 1];
    let members: Vec<_> = (0..max_size + INSERTS)
        .map(|index| Bytes::copy_from_slice(&(index as u64).to_be_bytes()))
        .collect();
    let scores: Vec<_> = (0..max_size + INSERTS * 2)
        .map(|index| score(index as u64))
        .collect();
    let mut insert_medians = Vec::with_capacity(SIZES.len());
    let mut update_medians = Vec::with_capacity(SIZES.len());

    for initial_size in SIZES {
        let mut insert_samples = Vec::with_capacity(TRIALS);
        let mut update_samples = Vec::with_capacity(TRIALS);
        for _ in 0..TRIALS {
            let mut insert_zset = ZSet::new();
            for index in 0..initial_size {
                let _ = insert_zset.insert(scores[index], members[index].clone());
            }

            let mut insert_elapsed = Duration::ZERO;
            for batch_start in (0..INSERTS).step_by(BATCH) {
                let batch_end = (batch_start + BATCH).min(INSERTS);
                for member in &members[batch_start..batch_end] {
                    insert_zset.remove_member(member);
                }
                let start = Instant::now();
                for index in batch_start..batch_end {
                    let member_index = initial_size + index;
                    let _ = insert_zset.insert(scores[member_index], members[member_index].clone());
                }
                insert_elapsed += start.elapsed();
            }
            insert_samples.push(insert_elapsed.as_nanos() as f64 / INSERTS as f64);
            black_box(insert_zset.len());

            let mut update_zset = ZSet::new();
            for index in 0..initial_size {
                let _ = update_zset.insert(scores[index], members[index].clone());
            }
            let start = Instant::now();
            for index in 0..INSERTS {
                let member_index = index % initial_size;
                let _ = update_zset.insert(scores[max_size + index], members[member_index].clone());
            }
            update_samples.push(start.elapsed().as_nanos() as f64 / INSERTS as f64);
            black_box(update_zset.len());
        }

        let insert_ns = median(&mut insert_samples);
        let update_ns = median(&mut update_samples);
        println!(
            "initial={initial_size} inserts={INSERTS} insert_ns/op={insert_ns:.1} update_ns/op={update_ns:.1}"
        );
        insert_medians.push(insert_ns);
        update_medians.push(update_ns);
    }

    let insert_growth = insert_medians[insert_medians.len() - 1] / insert_medians[0];
    let update_growth = update_medians[update_medians.len() - 1] / update_medians[0];
    println!("insert 1k_to_1m_growth={insert_growth:.2}x");
    println!("update 1k_to_1m_growth={update_growth:.2}x");
}
