pub(crate) fn get_bit(data: &[u8], offset: u64) -> u8 {
    let byte = (offset / 8) as usize;
    let bit = 7 - (offset % 8) as u8;
    data.get(byte).map_or(0, |value| (value >> bit) & 1)
}

pub(crate) fn set_bit(data: &mut [u8], offset: u64, value: u8) {
    let byte = (offset / 8) as usize;
    let bit = 7 - (offset % 8) as u8;
    let mask = 1 << bit;
    if value == 0 {
        data[byte] &= !mask;
    } else {
        data[byte] |= mask;
    }
}

#[cfg(test)]
pub(crate) fn read_bits(data: &[u8], offset: u64, width: u8) -> u64 {
    let mut value = 0;
    for index in 0..u64::from(width) {
        value = (value << 1) | u64::from(get_bit(data, offset + index));
    }
    value
}

pub(crate) fn write_bits(data: &mut [u8], offset: u64, width: u8, value: u64) {
    for index in 0..u64::from(width) {
        let shift = u32::from(width) - 1 - index as u32;
        set_bit(data, offset + index, ((value >> shift) & 1) as u8);
    }
}

pub(crate) fn signed_value(value: u64, width: u8) -> i64 {
    if width == 64 {
        value as i64
    } else if value & (1 << (width - 1)) != 0 {
        (value | (!0u64 << width)) as i64
    } else {
        value as i64
    }
}

pub(crate) fn count_bytes(data: &[u8]) -> u64 {
    let mut chunks = data.chunks_exact(8);
    let words = chunks
        .by_ref()
        .map(|chunk| {
            let mut bytes = [0; 8];
            bytes.copy_from_slice(chunk);
            u64::from_ne_bytes(bytes).count_ones() as u64
        })
        .sum::<u64>();
    words
        + chunks
            .remainder()
            .iter()
            .map(|byte| u64::from(byte.count_ones()))
            .sum::<u64>()
}

pub(crate) fn find_bit(data: &[u8], bit: u8) -> Option<usize> {
    let mut chunks = data.chunks_exact(8);
    let mut offset = 0;
    for chunk in &mut chunks {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(chunk);
        let word = u64::from_ne_bytes(bytes);
        if (bit == 1 && word != 0) || (bit == 0 && word != u64::MAX) {
            for (index, byte) in chunk.iter().copied().enumerate() {
                let matches = if bit == 1 { byte } else { !byte };
                if matches != 0 {
                    return Some(offset + index * 8 + matches.leading_zeros() as usize);
                }
            }
        }
        offset += 64;
    }
    for (index, byte) in chunks.remainder().iter().copied().enumerate() {
        let matches = if bit == 1 { byte } else { !byte };
        if matches != 0 {
            return Some(offset + index * 8 + matches.leading_zeros() as usize);
        }
    }
    None
}

pub(crate) fn find_bit_in_range(data: &[u8], start: u64, end: u64, bit: u8) -> Option<u64> {
    if start > end {
        return None;
    }
    let first_byte = (start / 8) as usize;
    let last_byte = (end / 8) as usize;
    if first_byte == last_byte {
        return (start..=end).find(|offset| get_bit(data, *offset) == bit);
    }
    let first_end = (first_byte as u64 + 1) * 8;
    if let Some(offset) = (start..first_end).find(|offset| get_bit(data, *offset) == bit) {
        return Some(offset);
    }
    let middle_start = first_byte + 1;
    if middle_start < last_byte {
        if let Some(offset) = find_bit(&data[middle_start..last_byte], bit) {
            return Some(middle_start as u64 * 8 + offset as u64);
        }
    }
    let last_start = last_byte as u64 * 8;
    (last_start..=end).find(|offset| get_bit(data, *offset) == bit)
}

pub(crate) fn count_bits(data: &[u8], start: u64, end: u64) -> u64 {
    if start > end {
        return 0;
    }
    let first_byte = (start / 8) as usize;
    let last_byte = (end / 8) as usize;
    let first_bit = (start % 8) as u8;
    let last_bit = (end % 8) as u8;
    if first_byte == last_byte {
        let width = last_bit - first_bit + 1;
        let mask = (((1u16 << width) - 1) as u8) << (7 - last_bit);
        return u64::from((data[first_byte] & mask).count_ones());
    }

    let mut count = 0;
    let first_mask = 0xff >> first_bit;
    count += u64::from((data[first_byte] & first_mask).count_ones());
    count += count_bytes(&data[first_byte + 1..last_byte]);
    let last_mask = 0xff << (7 - last_bit);
    count + u64::from((data[last_byte] & last_mask).count_ones())
}

#[cfg(test)]
mod tests {
    use super::{
        count_bits, count_bytes, find_bit, find_bit_in_range, get_bit, read_bits, set_bit,
        signed_value, write_bits,
    };

    #[test]
    fn bit_fields_use_network_order_and_sign_extend() {
        let mut data = [0u8; 3];
        write_bits(&mut data, 3, 5, 23);
        assert_eq!(data, [0x17, 0, 0]);
        assert_eq!(read_bits(&data, 3, 5), 23);
        write_bits(&mut data, 8, 8, 0xff);
        assert_eq!(signed_value(read_bits(&data, 8, 8), 8), -1);
        assert_eq!(get_bit(&data, 7), 1);
        set_bit(&mut data, 7, 0);
        assert_eq!(get_bit(&data, 7), 0);
    }

    #[test]
    fn bit_count_handles_unaligned_ranges() {
        assert_eq!(count_bits(&[0xff, 0x81], 1, 9), 8);
        assert_eq!(count_bits(&[0xff, 0x81], 0, 15), 10);
    }

    #[test]
    fn word_scans_count_and_find_network_order_bits() {
        let data = [0xff, 0x00, 0x80, 0x01, 0, 0, 0, 0, 0x04, 0x00];
        assert_eq!(count_bytes(&data), 11);
        assert_eq!(find_bit(&data, 1), Some(0));
        assert_eq!(find_bit(&data[1..], 1), Some(8));
        assert_eq!(find_bit(&data, 0), Some(8));
        assert_eq!(find_bit(&[0xff; 8], 0), None);
        assert_eq!(find_bit_in_range(&data, 3, 66, 1), Some(3));
        assert_eq!(find_bit_in_range(&data, 8, 15, 1), None);
    }
}
