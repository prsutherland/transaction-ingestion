use std::error::Error;

pub const ROUTER_BATCH_SIZE: usize = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct RowRef {
    pub start: usize,
    pub end: usize,
}

impl RowRef {
    #[inline]
    pub fn as_slice<'a>(&self, bytes: &'a [u8]) -> Result<&'a [u8], Box<dyn Error>> {
        if self.start > self.end || self.end > bytes.len() {
            return Err("invalid row reference bounds".into());
        }
        Ok(&bytes[self.start..self.end])
    }
}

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
    pub fn new() -> Self {
        Self {
            rows: [RowRef::default(); ROUTER_BATCH_SIZE],
            len: 0,
        }
    }

    #[inline]
    pub fn push(&mut self, row_ref: RowRef) {
        let idx = self.len as usize;
        self.rows[idx] = row_ref;
        self.len += 1;
    }

    #[inline]
    pub fn is_full(&self) -> bool {
        self.len as usize == ROUTER_BATCH_SIZE
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    pub fn clear(&mut self) {
        self.len = 0;
    }

    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = RowRef> + '_ {
        self.rows[..self.len as usize].iter().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::{ROUTER_BATCH_SIZE, RowBatch, RowRef};

    #[test]
    fn row_ref_as_slice_validates_bounds() {
        let bytes = b"abcdef";
        let row_ref = RowRef { start: 1, end: 4 };
        let invalid_order = RowRef { start: 5, end: 4 };
        let invalid_end = RowRef { start: 0, end: 10 };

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
