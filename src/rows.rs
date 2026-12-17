//! Immutable indexed rows with sharing across page boundaries.
use std::{
    ops::{Index, Range},
    sync::Arc,
};

#[derive(Debug)]
struct Block<T> {
    start: usize,
    data: Arc<[T]>,
}

/// An ordered list of shared immutable batches. Clones share its index.
#[derive(Debug)]
pub struct Rows<T> {
    blocks: Arc<[Block<T>]>,
    len: usize,
}

impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self {
            blocks: Arc::default(),
            len: 0,
        }
    }
}
impl<T> Clone for Rows<T> {
    fn clone(&self) -> Self {
        Self {
            blocks: Arc::clone(&self.blocks),
            len: self.len,
        }
    }
}
impl<T> From<Vec<T>> for Rows<T> {
    fn from(data: Vec<T>) -> Self {
        Self::from(Arc::<[T]>::from(data))
    }
}
impl<T> From<Arc<[T]>> for Rows<T> {
    fn from(data: Arc<[T]>) -> Self {
        if data.is_empty() {
            return Self::default();
        }
        Self {
            len: data.len(),
            blocks: Arc::from([Block { start: 0, data }]),
        }
    }
}
impl<T> Rows<T> {
    /// Total number of loaded rows across batches.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }
    /// Whether the list has no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    /// Reads a row without loading another batch.
    #[must_use]
    pub fn get(&self, index: usize) -> Option<&T> {
        let block = self.blocks.get(
            self.blocks
                .partition_point(|b| b.start <= index)
                .checked_sub(1)?,
        )?;
        block.data.get(index - block.start)
    }
    /// Index of the first row after a sorted prefix, without flattening the blocks.
    pub fn partition_point(&self, mut matches: impl FnMut(&T) -> bool) -> usize {
        let i = self.blocks.partition_point(|b| matches(&b.data[0]));
        i.checked_sub(1).map_or(0, |b| {
            self.blocks[b].start + self.blocks[b].data.partition_point(matches)
        })
    }
    /// First loaded row, if present.
    #[must_use]
    pub fn first(&self) -> Option<&T> {
        self.blocks.first()?.data.first()
    }
    /// Last loaded row, if present.
    #[must_use]
    pub fn last(&self) -> Option<&T> {
        self.blocks.last()?.data.last()
    }
    /// Iterates in display order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        self.blocks.iter().flat_map(|b| b.data.iter())
    }
    /// Returns rows on both sides of a batch boundary without copying payloads.
    #[must_use]
    pub fn joined(&self, right: &Self) -> Self {
        if right.is_empty() {
            return self.clone();
        }
        if self.is_empty() {
            return right.clone();
        }
        let mut blocks = Vec::with_capacity(self.blocks.len() + right.blocks.len());
        for (side, offset) in [(self, 0), (right, self.len)] {
            blocks.extend(side.blocks.iter().map(|b| Block {
                start: b.start + offset,
                data: Arc::clone(&b.data),
            }));
        }
        Self {
            blocks: blocks.into(),
            len: self.len + right.len,
        }
    }
    /// Whether an equal row is present.
    pub fn contains(&self, item: &T) -> bool
    where
        T: PartialEq,
    {
        self.iter().any(|r| r == item)
    }
    /// Replaces only the indexed batch. Out-of-range indices return no value.
    #[must_use]
    pub fn replacing(&self, index: usize, value: T) -> Option<Self>
    where
        T: Clone,
    {
        if index >= self.len {
            return None;
        }
        let mut copy = self.clone();
        let mut data = Some(value);
        copy.blocks = self
            .blocks
            .iter()
            .map(|block| {
                let mut next = Arc::clone(&block.data);
                if let Some(i) = index.checked_sub(block.start).filter(|i| *i < next.len())
                    && let Some(value) = data.take()
                {
                    Arc::make_mut(&mut next)[i] = value;
                }
                Block {
                    start: block.start,
                    data: next,
                }
            })
            .collect();
        Some(copy)
    }
}
impl<T: PartialEq> PartialEq for Rows<T> {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        if Arc::ptr_eq(&self.blocks, &other.blocks) {
            return true;
        }
        if self.blocks.len() == other.blocks.len()
            && self
                .blocks
                .iter()
                .zip(other.blocks.iter())
                .all(|(a, b)| a.start == b.start)
        {
            return self
                .blocks
                .iter()
                .zip(other.blocks.iter())
                .all(|(a, b)| Arc::ptr_eq(&a.data, &b.data) || a.data == b.data);
        }
        self.iter().eq(other.iter())
    }
}
impl<T: Eq> Eq for Rows<T> {}
impl<T> Index<usize> for Rows<T> {
    type Output = T;
    fn index(&self, index: usize) -> &Self::Output {
        self.get(index).expect("row index outside the loaded list")
    }
}
/// Iterates over a fixed list, independent of later publications.
#[derive(Debug)]
pub struct RowIter<'a, T> {
    rows: &'a Rows<T>,
    range: Range<usize>,
}
impl<'a, T> Iterator for RowIter<'a, T> {
    type Item = &'a T;
    fn next(&mut self) -> Option<Self::Item> {
        self.rows.get(self.range.next()?)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.range.size_hint()
    }
}
impl<T> DoubleEndedIterator for RowIter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.rows.get(self.range.next_back()?)
    }
}
impl<T> ExactSizeIterator for RowIter<'_, T> {}
impl<'a, T> IntoIterator for &'a Rows<T> {
    type Item = &'a T;
    type IntoIter = RowIter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        RowIter {
            rows: self,
            range: 0..self.len,
        }
    }
}

impl<T> Rows<T> {
    /// Finds changed key ranges between two loaded lists with unique stable keys.
    ///
    /// Each pair gives an old range to remove and a new range to insert.
    /// Apply pairs in reverse order. A contiguous insertion at each end
    /// needs two pairs. Other changes fit in at most one replacement.
    pub fn key_edits<K: Eq>(
        &self,
        old: &Self,
        key: impl Fn(&T) -> K,
    ) -> Vec<(Range<usize>, Range<usize>)> {
        let prefix = self.common(old, 0, &key);
        if prefix == old.len || prefix == self.len {
            return if old.len == self.len {
                Vec::new()
            } else {
                vec![(prefix..old.len, prefix..self.len)]
            };
        }
        if prefix == 0 && self.len > old.len {
            let first = key(&old[0]);
            if let Some(offset) = self
                .iter()
                .take(self.len - old.len + 1)
                .position(|v| key(v) == first)
                && self.common(old, offset, &key) == old.len
            {
                let end = offset + old.len;
                let mut edits = vec![(0..0, 0..offset)];
                if end < self.len {
                    edits.push((old.len..old.len, end..self.len));
                }
                return edits;
            }
        }
        let suffix = self
            .iter()
            .rev()
            .zip(old.iter().rev())
            .take(self.len.min(old.len) - prefix)
            .take_while(|(a, b)| key(a) == key(b))
            .count();
        vec![(prefix..old.len - suffix, prefix..self.len - suffix)]
    }

    // Compare aligned immutable slices even when the page boundaries differ.
    fn common<K: Eq>(&self, old: &Self, offset: usize, key: &impl Fn(&T) -> K) -> usize {
        let mut shared = 0;
        let mut right = self
            .blocks
            .partition_point(|b| b.start <= offset)
            .saturating_sub(1);
        for block in old.blocks.iter() {
            let mut left = block.data.as_ref();
            while !left.is_empty() {
                let Some(other) = self.blocks.get(right) else {
                    return shared;
                };
                let rows = &other.data[offset + shared - other.start..];
                let n = rows.len().min(left.len());
                if !std::ptr::eq(left.as_ptr(), rows.as_ptr())
                    && let Some(i) = left.iter().zip(rows).position(|(a, b)| key(a) != key(b))
                {
                    return shared + i;
                }
                shared += n;
                left = &left[n..];
                right += usize::from(n == rows.len());
            }
        }
        shared
    }
}
