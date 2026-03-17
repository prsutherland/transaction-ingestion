use super::error::CsvError;

/// Router batch width tuned to amortize queue handoff overhead.
///
/// Assumption: larger batches reduce cross-thread traffic more than they increase
/// tail latency for this workload profile.
pub const ROUTER_BATCH_SIZE: usize = 2048;

/// Byte-range pointer to a single CSV row inside a shared input buffer.
///
/// Why this type exists: workers can parse in place without copying row data.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RowRef {
    pub start: usize,
    pub end: usize,
    pub client: u16,
}

impl RowRef {
    #[inline]
    /// Borrow the referenced row from a backing byte slice.
    ///
    /// Assumption: callers preserve the lifetime of `bytes` for as long as any
    /// `RowRef` is in flight.
    pub fn as_slice<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], CsvError> {
        if self.start > self.end || self.end > bytes.len() {
            return Err(CsvError::InvalidRowReferenceBounds);
        }
        Ok(&bytes[self.start..self.end])
    }
}

/// Fixed-size row container passed between router and workers.
///
/// Why fixed-size: avoids repeated allocations in the hot path and allows batch
/// buffers to be recycled between threads.
#[derive(Clone)]
pub struct RowBatch {
    rows: [RowRef; ROUTER_BATCH_SIZE],
    len: u16,
}

impl Default for RowBatch {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl RowBatch {
    #[inline]
    /// Build an empty reusable batch.
    pub fn new() -> Self {
        Self {
            rows: [RowRef::default(); ROUTER_BATCH_SIZE],
            len: 0,
        }
    }

    #[inline]
    /// Append one row reference.
    ///
    /// Assumption: callers only push when the batch is not full.
    pub fn push(&mut self, row_ref: RowRef) {
        debug_assert!(!self.is_full());
        let idx = self.len as usize;
        self.rows[idx] = row_ref;
        self.len += 1;
    }

    #[inline]
    /// Check whether router handoff threshold is reached.
    pub fn is_full(&self) -> bool {
        self.len as usize == ROUTER_BATCH_SIZE
    }

    #[inline]
    /// Check whether the batch currently contains any rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    /// Reset logical length while keeping allocated storage for reuse.
    pub fn clear(&mut self) {
        self.len = 0;
    }

    #[inline]
    /// Iterate over stored row references.
    pub fn iter(&self) -> impl Iterator<Item = &RowRef> + '_ {
        self.rows[..self.len as usize].iter()
    }
}

#[cfg(test)]
mod tests {
    use super::{ROUTER_BATCH_SIZE, RowBatch, RowRef};

    #[test]
    fn row_ref_as_slice_validates_bounds() {
        let bytes = b"abcdef";
        let row_ref = RowRef {
            start: 1,
            end: 4,
            client: 0,
        };
        let invalid_order = RowRef {
            start: 5,
            end: 4,
            client: 0,
        };
        let invalid_end = RowRef {
            start: 0,
            end: 10,
            client: 0,
        };

        assert_eq!(row_ref.as_slice(bytes).expect("valid range"), b"bcd");
        assert_eq!(
            invalid_order
                .as_slice(bytes)
                .expect_err("start > end should fail")
                .to_string(),
            "invalid row reference bounds"
        );
        assert_eq!(
            invalid_end
                .as_slice(bytes)
                .expect_err("end out of bounds should fail")
                .to_string(),
            "invalid row reference bounds"
        );
    }

    #[test]
    fn row_batch_tracks_full_and_clear() {
        let mut batch = RowBatch::new();
        assert!(batch.is_empty());
        assert!(!batch.is_full());

        for i in 0..ROUTER_BATCH_SIZE {
            batch.push(RowRef {
                start: i,
                end: i + 1,
                client: 0,
            });
        }

        assert!(batch.is_full());
        assert!(!batch.is_empty());
        assert_eq!(batch.iter().count(), ROUTER_BATCH_SIZE);

        batch.clear();
        assert!(batch.is_empty());
        assert_eq!(batch.iter().count(), 0);
    }
}
