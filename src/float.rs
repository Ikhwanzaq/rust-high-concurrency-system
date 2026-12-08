extern "C" {
    fn rhcs_incrbyfloat(
        current: *const u8,
        current_len: usize,
        increment: *const u8,
        increment_len: usize,
        output: *mut u8,
        output_capacity: usize,
        output_len: *mut usize,
    ) -> i32;
    fn rhcs_hll_estimate(histogram: *const u32) -> u64;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Invalid,
    NonFinite,
    Formatting,
}

pub(crate) fn increment(current: &[u8], increment: &[u8]) -> Result<Vec<u8>, Error> {
    let mut output = vec![0; 5 * 1024];
    let mut output_len = 0;
    // SAFETY: each input pointer is valid for its slice length, and output is
    // writable for the capacity passed to the C function.
    let result = unsafe {
        rhcs_incrbyfloat(
            current.as_ptr(),
            current.len(),
            increment.as_ptr(),
            increment.len(),
            output.as_mut_ptr(),
            output.len(),
            &mut output_len,
        )
    };
    match result {
        0 => {
            output.truncate(output_len);
            Ok(output)
        }
        1 => Err(Error::Invalid),
        2 => Err(Error::NonFinite),
        _ => Err(Error::Formatting),
    }
}

pub(crate) fn estimate_hll(histogram: &[u32; 64]) -> u64 {
    // SAFETY: the histogram pointer refers to exactly 64 initialized counters.
    unsafe { rhcs_hll_estimate(histogram.as_ptr()) }
}
