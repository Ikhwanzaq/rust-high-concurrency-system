use bytes::Bytes;

const HEADER_LEN: usize = 16;
const REGISTER_COUNT: usize = 1 << 14;
const REGISTER_BITS: u8 = 6;
const DENSE_LEN: usize = HEADER_LEN + REGISTER_COUNT * REGISTER_BITS as usize / 8;
const SPARSE_LIMIT: usize = 3000;
const HASH_SEED: u32 = 0xadc8_3b19;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Encoding {
    Dense,
    Sparse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Error {
    WrongType,
    InvalidObject,
}

fn header(data: &[u8]) -> Result<Encoding, Error> {
    if data.len() < HEADER_LEN || &data[..4] != b"HYLL" {
        return Err(Error::WrongType);
    }
    let encoding = match data[4] {
        0 if data.len() == DENSE_LEN => Encoding::Dense,
        0 => return Err(Error::WrongType),
        1 => Encoding::Sparse,
        _ => return Err(Error::WrongType),
    };
    Ok(encoding)
}

pub(crate) fn encoding(data: &[u8]) -> Result<Encoding, Error> {
    let encoding = header(data)?;
    if encoding == Encoding::Sparse {
        if data.len() > SPARSE_LIMIT {
            return Err(Error::InvalidObject);
        }
        decode_sparse(&data[HEADER_LEN..])?;
    }
    Ok(encoding)
}

fn new_header(encoding: Encoding) -> [u8; HEADER_LEN] {
    let mut header = [0; HEADER_LEN];
    header[..4].copy_from_slice(b"HYLL");
    header[4] = match encoding {
        Encoding::Dense => 0,
        Encoding::Sparse => 1,
    };
    header[15] = 0x80;
    header
}

#[cfg(test)]
pub(crate) fn empty() -> Bytes {
    let mut data = Vec::with_capacity(HEADER_LEN + 2);
    data.extend_from_slice(&new_header(Encoding::Sparse));
    data.extend_from_slice(&[0x7f, 0xff]);
    Bytes::from(data)
}

fn decode_sparse(data: &[u8]) -> Result<Vec<u8>, Error> {
    let mut registers = vec![0; REGISTER_COUNT];
    let mut position = 0usize;
    let mut index = 0usize;
    while position < data.len() {
        let opcode = data[position];
        let (run, value, width) = match opcode & 0xc0 {
            0 => (usize::from(opcode & 0x3f) + 1, 0, 1),
            0x40 => {
                let Some(second) = data.get(position + 1) else {
                    return Err(Error::InvalidObject);
                };
                (
                    ((usize::from(opcode & 0x3f) << 8) | usize::from(*second)) + 1,
                    0,
                    2,
                )
            }
            0x80 => (
                usize::from(opcode & 0x03) + 1,
                ((opcode >> 2) & 0x1f) + 1,
                1,
            ),
            _ => return Err(Error::InvalidObject),
        };
        let end = index.checked_add(run).ok_or(Error::InvalidObject)?;
        if end > REGISTER_COUNT {
            return Err(Error::InvalidObject);
        }
        if value != 0 {
            registers[index..end].fill(value);
        }
        index = end;
        position += width;
    }
    if index != REGISTER_COUNT {
        return Err(Error::InvalidObject);
    }
    Ok(registers)
}

fn encode_sparse(registers: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::new();
    let mut index = 0;
    while index < registers.len() {
        let value = registers[index];
        let mut end = index + 1;
        while end < registers.len() && registers[end] == value {
            end += 1;
        }
        let mut run = end - index;
        if value == 0 {
            while run > 64 {
                let length = run.min(16_384);
                let encoded_length = length - 1;
                encoded.push(0x40 | ((encoded_length >> 8) as u8));
                encoded.push(encoded_length as u8);
                run -= length;
                index += length;
            }
            if run > 0 {
                encoded.push((run - 1) as u8);
                index += run;
            }
        } else {
            while run > 0 {
                let length = run.min(4);
                encoded.push(0x80 | ((value - 1) << 2) | (length as u8 - 1));
                run -= length;
                index += length;
            }
        }
    }
    encoded
}

fn dense_register(data: &[u8], index: usize) -> u8 {
    let bit = index * REGISTER_BITS as usize;
    let byte = HEADER_LEN + bit / 8;
    let shift = bit % 8;
    let pair = u16::from(data[byte]) | (u16::from(data.get(byte + 1).copied().unwrap_or(0)) << 8);
    ((pair >> shift) & 0x3f) as u8
}

fn set_dense_register(data: &mut [u8], index: usize, value: u8) {
    let bit = index * REGISTER_BITS as usize;
    let byte = HEADER_LEN + bit / 8;
    let shift = bit % 8;
    let pair = u16::from(data[byte]) | (u16::from(data.get(byte + 1).copied().unwrap_or(0)) << 8);
    let mask = 0x3fu16 << shift;
    let pair = (pair & !mask) | (u16::from(value) << shift);
    data[byte] = pair as u8;
    if let Some(next) = data.get_mut(byte + 1) {
        *next = (pair >> 8) as u8;
    }
}

fn encode_dense(registers: &[u8], header: &[u8]) -> Bytes {
    let mut data = vec![0; DENSE_LEN];
    data[..HEADER_LEN].copy_from_slice(header);
    data[4] = 0;
    for (index, value) in registers.iter().copied().enumerate() {
        set_dense_register(&mut data, index, value);
    }
    Bytes::from(data)
}

fn encode_sparse_value(registers: &[u8], header: &[u8]) -> Bytes {
    let payload = encode_sparse(registers);
    let mut data = Vec::with_capacity(HEADER_LEN + payload.len());
    data.extend_from_slice(header);
    data[4] = 1;
    data.extend_from_slice(&payload);
    Bytes::from(data)
}

fn decode_registers(data: &[u8], encoding: Encoding) -> Result<Vec<u8>, Error> {
    match encoding {
        Encoding::Sparse => decode_sparse(&data[HEADER_LEN..]),
        Encoding::Dense => Ok((0..REGISTER_COUNT)
            .map(|index| dense_register(data, index))
            .collect()),
    }
}

fn hash64(data: &[u8], seed: u32) -> u64 {
    const MULTIPLIER: u64 = 0xc6a4_a793_5bd1_e995;
    let mut hash = u64::from(seed) ^ (data.len() as u64).wrapping_mul(MULTIPLIER);
    let mut chunks = data.chunks_exact(8);
    for chunk in &mut chunks {
        let mut value = u64::from_le_bytes(chunk.try_into().expect("eight-byte chunk"));
        value = value.wrapping_mul(MULTIPLIER);
        value ^= value >> 47;
        value = value.wrapping_mul(MULTIPLIER);
        hash ^= value;
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    let remainder = chunks.remainder();
    for (index, byte) in remainder.iter().copied().enumerate() {
        hash ^= u64::from(byte) << (index * 8);
    }
    if !remainder.is_empty() {
        hash = hash.wrapping_mul(MULTIPLIER);
    }
    hash ^= hash >> 47;
    hash = hash.wrapping_mul(MULTIPLIER);
    hash ^ (hash >> 47)
}

fn hash_register(data: &[u8]) -> (usize, u8) {
    let hash = hash64(data, HASH_SEED);
    let index = (hash & ((REGISTER_COUNT as u64) - 1)) as usize;
    let remainder = (hash >> 14) | (1u64 << 50);
    (index, remainder.trailing_zeros() as u8 + 1)
}

fn update_cache_invalid(header: &mut [u8]) {
    header[15] |= 0x80;
}

fn invalidate(data: &mut [u8]) {
    data[15] |= 0x80;
}

pub(crate) fn add(data: Option<&[u8]>, elements: &[Bytes]) -> Result<(Bytes, bool, bool), Error> {
    let created = data.is_none();
    let (mut header, initial_encoding, mut registers) = if let Some(data) = data {
        let encoding = encoding(data)?;
        (
            data[..HEADER_LEN].to_vec(),
            encoding,
            decode_registers(data, encoding)?,
        )
    } else {
        (
            new_header(Encoding::Sparse).to_vec(),
            Encoding::Sparse,
            vec![0; REGISTER_COUNT],
        )
    };
    let mut dense = initial_encoding == Encoding::Dense;
    let mut changed = created;
    for element in elements {
        let (index, value) = hash_register(element);
        if value <= registers[index] {
            continue;
        }
        registers[index] = value;
        changed = true;
        if value > 32 {
            dense = true;
        }
    }
    if !changed {
        return Ok((
            Bytes::copy_from_slice(data.expect("existing HLL")),
            false,
            false,
        ));
    }
    if !dense && HEADER_LEN + encode_sparse(&registers).len() > SPARSE_LIMIT {
        dense = true;
    }
    update_cache_invalid(&mut header);
    let updated = if dense {
        encode_dense(&registers, &header)
    } else {
        encode_sparse_value(&registers, &header)
    };
    Ok((updated, true, created))
}

pub(crate) fn cardinality(data: &[u8]) -> Result<(u64, Option<Bytes>), Error> {
    let encoding = encoding(data)?;
    if data[15] & 0x80 == 0 {
        return Ok((
            u64::from_le_bytes(data[8..16].try_into().expect("eight-byte cache")),
            None,
        ));
    }
    let registers = decode_registers(data, encoding)?;
    let value = estimate(&registers);
    let mut cached = Bytes::copy_from_slice(data).to_vec();
    cached[8..16].copy_from_slice(&value.to_le_bytes());
    invalidate(&mut cached);
    cached[15] &= 0x7f;
    Ok((value, Some(Bytes::from(cached))))
}

pub(crate) fn registers(data: &[u8]) -> Result<Vec<u8>, Error> {
    let encoding = encoding(data)?;
    decode_registers(data, encoding)
}

pub(crate) fn union_cardinality(inputs: &[Option<Bytes>]) -> Result<u64, Error> {
    let mut merged = vec![0; REGISTER_COUNT];
    for input in inputs.iter().flatten() {
        let encoding = encoding(input)?;
        for (target, source) in merged.iter_mut().zip(decode_registers(input, encoding)?) {
            *target = (*target).max(source);
        }
    }
    Ok(estimate(&merged))
}

pub(crate) fn to_dense(data: &[u8]) -> Result<(Bytes, bool), Error> {
    let encoding = encoding(data)?;
    if encoding == Encoding::Dense {
        return Ok((Bytes::copy_from_slice(data), false));
    }
    let registers = decode_registers(data, encoding)?;
    let value = encode_dense(&registers, &data[..HEADER_LEN]);
    Ok((value, true))
}

pub(crate) fn merge(
    inputs: &[Option<&[u8]>],
    destination: Option<&[u8]>,
) -> Result<(Bytes, bool, bool), Error> {
    let mut registers = vec![0; REGISTER_COUNT];
    let mut dense = destination.is_some_and(|value| header(value) == Ok(Encoding::Dense));
    for input in inputs.iter().flatten() {
        let encoding = encoding(input)?;
        dense |= encoding == Encoding::Dense;
        for (target, source) in registers.iter_mut().zip(decode_registers(input, encoding)?) {
            *target = (*target).max(source);
        }
    }
    let created = destination.is_none();
    let mut changed = created;
    if let Some(destination) = destination {
        let encoding = encoding(destination)?;
        let old = decode_registers(destination, encoding)?;
        changed |= old != registers;
    }
    if !changed {
        return Ok((
            Bytes::copy_from_slice(destination.expect("unchanged destination")),
            false,
            false,
        ));
    }
    if !dense {
        let sparse = encode_sparse(&registers);
        dense =
            registers.iter().any(|value| *value > 32) || HEADER_LEN + sparse.len() > SPARSE_LIMIT;
    }
    let mut output_header = destination.map_or_else(
        || {
            new_header(if dense {
                Encoding::Dense
            } else {
                Encoding::Sparse
            })
            .to_vec()
        },
        |value| value[..HEADER_LEN].to_vec(),
    );
    output_header[4] = if dense { 0 } else { 1 };
    update_cache_invalid(&mut output_header);
    let value = if dense {
        encode_dense(&registers, &output_header)
    } else {
        encode_sparse_value(&registers, &output_header)
    };
    Ok((value, true, created))
}

fn estimate(registers: &[u8]) -> u64 {
    let mut histogram = [0u32; 64];
    for value in registers {
        histogram[*value as usize] += 1;
    }
    crate::float::estimate_hll(&histogram)
}

#[cfg(test)]
mod tests {
    use super::{
        add, cardinality, empty, encoding, merge, new_header, registers, set_dense_register,
        to_dense, Encoding, DENSE_LEN, HEADER_LEN, SPARSE_LIMIT,
    };
    use bytes::Bytes;

    #[test]
    fn empty_hll_has_redis_sparse_header() {
        let hll = empty();
        assert_eq!(&hll[..4], b"HYLL");
        assert_eq!(hll[4], 1);
        assert_eq!(&hll[16..], &[0x7f, 0xff]);
        assert_eq!(encoding(&hll), Ok(Encoding::Sparse));
        assert_eq!(cardinality(&hll).unwrap().0, 0);
    }

    #[test]
    fn add_is_idempotent_and_dense_conversion_preserves_registers() {
        let element = Bytes::from_static(b"element");
        let (hll, changed, created) = add(None, std::slice::from_ref(&element)).unwrap();
        assert!(changed && created);
        let (count, cached) = cardinality(&hll).unwrap();
        assert!(count > 0);
        let cached = cached.unwrap();
        assert_eq!(cached[15] & 0x80, 0);
        let (again, changed, created) = add(Some(&hll), &[element]).unwrap();
        assert!(!changed && !created);
        assert_eq!(again, hll);
        let (dense, converted) = to_dense(&hll).unwrap();
        assert!(converted);
        assert_eq!(registers(&hll).unwrap(), registers(&dense).unwrap());
        assert_eq!(encoding(&dense), Ok(Encoding::Dense));
    }

    #[test]
    fn invalid_hll_headers_are_wrongtype() {
        let mut corrupt = empty().to_vec();
        corrupt[4] = 2;
        assert_eq!(encoding(&corrupt), Err(super::Error::WrongType));
        assert_eq!(encoding(b"ordinary string"), Err(super::Error::WrongType));
    }

    #[test]
    fn invalid_sparse_opcodes_and_dense_lengths_are_rejected() {
        let mut sparse = empty().to_vec();
        sparse[16] = 0xc0;
        assert_eq!(encoding(&sparse), Err(super::Error::InvalidObject));

        let mut too_large = vec![0; SPARSE_LIMIT + 1];
        too_large[..HEADER_LEN].copy_from_slice(&new_header(Encoding::Sparse));
        assert_eq!(encoding(&too_large), Err(super::Error::InvalidObject));

        let mut truncated_dense = vec![0; DENSE_LEN - 1];
        truncated_dense[..HEADER_LEN].copy_from_slice(&new_header(Encoding::Dense));
        assert_eq!(encoding(&truncated_dense), Err(super::Error::WrongType));

        let mut dense = vec![0; DENSE_LEN];
        dense[..HEADER_LEN].copy_from_slice(&new_header(Encoding::Dense));
        set_dense_register(&mut dense, 0, 63);
        assert_eq!(encoding(&dense), Ok(Encoding::Dense));
        assert_eq!(cardinality(&dense).unwrap().0, 1);
    }

    #[test]
    fn merge_preserves_register_maxima() {
        let first = add(None, &[Bytes::from_static(b"first")]).unwrap().0;
        let second = add(None, &[Bytes::from_static(b"second")]).unwrap().0;
        let (merged, changed, created) = merge(&[Some(&first), Some(&second)], None).unwrap();
        assert!(changed && created);
        for (actual, left, right) in registers(&merged)
            .unwrap()
            .into_iter()
            .zip(registers(&first).unwrap())
            .zip(registers(&second).unwrap())
            .map(|((actual, left), right)| (actual, left, right))
        {
            assert_eq!(actual, left.max(right));
        }
    }
}
