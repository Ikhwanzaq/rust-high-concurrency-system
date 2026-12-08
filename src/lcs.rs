#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Match {
    pub(crate) a_start: usize,
    pub(crate) a_end: usize,
    pub(crate) b_start: usize,
    pub(crate) b_end: usize,
    pub(crate) len: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    TooLong,
    TooMuchMemory,
    Allocation,
}

pub(crate) struct Output {
    pub(crate) length: usize,
    pub(crate) value: Vec<u8>,
    pub(crate) matches: Vec<Match>,
}

pub(crate) fn compute(
    a: &[u8],
    b: &[u8],
    compute_matches: bool,
) -> std::result::Result<Output, Error> {
    if a.len() >= u32::MAX as usize - 1 || b.len() >= u32::MAX as usize - 1 {
        return Err(Error::TooLong);
    }
    let rows = a.len() + 1;
    let columns = b.len() + 1;
    let cells = rows.checked_mul(columns).ok_or(Error::TooMuchMemory)?;
    let bytes = cells
        .checked_mul(std::mem::size_of::<u32>())
        .ok_or(Error::TooMuchMemory)?;
    if bytes > 512 << 20 {
        return Err(Error::TooMuchMemory);
    }
    let mut table = Vec::new();
    table
        .try_reserve_exact(cells)
        .map_err(|_| Error::Allocation)?;
    table.resize(cells, 0u32);
    let at = |i: usize, j: usize| i * columns + j;
    for i in 1..rows {
        for j in 1..columns {
            table[at(i, j)] = if a[i - 1] == b[j - 1] {
                table[at(i - 1, j - 1)] + 1
            } else {
                table[at(i - 1, j)].max(table[at(i, j - 1)])
            };
        }
    }
    let length = table[at(a.len(), b.len())] as usize;
    let (value, matches) = if compute_matches {
        let mut value = vec![0; length];
        let mut index = length;
        let mut i = a.len();
        let mut j = b.len();
        let mut matches = Vec::new();
        let mut a_start = a.len();
        let mut a_end = 0;
        let mut b_start = 0;
        let mut b_end = 0;
        while i > 0 && j > 0 {
            let mut emit = false;
            if a[i - 1] == b[j - 1] {
                value[index - 1] = a[i - 1];
                if a_start == a.len() {
                    a_start = i - 1;
                    a_end = i - 1;
                    b_start = j - 1;
                    b_end = j - 1;
                } else if a_start == i && b_start == j {
                    a_start -= 1;
                    b_start -= 1;
                } else {
                    emit = true;
                }
                if a_start == 0 || b_start == 0 {
                    emit = true;
                }
                index -= 1;
                i -= 1;
                j -= 1;
            } else {
                let previous_a = table[at(i - 1, j)];
                let previous_b = table[at(i, j - 1)];
                if previous_a > previous_b {
                    i -= 1;
                } else {
                    j -= 1;
                }
                if a_start != a.len() {
                    emit = true;
                }
            }
            if emit {
                let len = a_end - a_start + 1;
                matches.push(Match {
                    a_start,
                    a_end,
                    b_start,
                    b_end,
                    len,
                });
                a_start = a.len();
            }
        }
        (value, matches)
    } else {
        (Vec::new(), Vec::new())
    };
    Ok(Output {
        length,
        value,
        matches,
    })
}
