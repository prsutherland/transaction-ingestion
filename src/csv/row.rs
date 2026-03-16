use std::error::Error;

pub const ROUTER_BATCH_SIZE: usize = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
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

#[derive(Clone, Copy)]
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
