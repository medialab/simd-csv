use std::iter::Copied;
use std::ops::Index;
use std::slice::Iter;

use super::SelectedColumn;

type IndicesIter<'a> = Copied<Iter<'a, usize>>;

pub trait ContainsIndex {
    fn contains_index(&self, index: &usize) -> bool;
}

impl ContainsIndex for usize {
    #[inline(always)]
    fn contains_index(&self, index: &usize) -> bool {
        self == index
    }
}

impl ContainsIndex for &[usize] {
    #[inline(always)]
    fn contains_index(&self, index: &usize) -> bool {
        self.contains(index)
    }
}

impl ContainsIndex for &Selection {
    #[inline(always)]
    fn contains_index(&self, index: &usize) -> bool {
        self.contains(index)
    }
}

/// A aligned selection of column indices.
#[derive(Clone, Debug)]
pub struct Selection {
    indices: Vec<usize>,
    alignment: usize,
}

impl Selection {
    pub fn new(indices: Vec<usize>, alignment: usize) -> Self {
        debug_assert!(indices.iter().all(|i| *i < alignment));

        Self { indices, alignment }
    }

    /// Create an empty selection with given alignement
    pub fn empty(alignment: usize) -> Self {
        Self {
            indices: Vec::new(),
            alignment,
        }
    }

    /// Create a full selection having all indices in the 0..len range.
    pub fn full(len: usize) -> Self {
        Self::new((0..len).collect(), len)
    }

    /// Create a full selection having all indices in the 0..len range but the given one.
    pub fn without<T: ContainsIndex>(indices: T, alignment: usize) -> Self {
        Self::new(
            (0..alignment)
                .filter(|i| !indices.contains_index(i))
                .collect(),
            alignment,
        )
    }

    /// Returns `None` if some of the given columns are missing.
    pub fn from_selected_columns(columns: &[SelectedColumn], alignment: usize) -> Option<Self> {
        columns
            .iter()
            .map(|col| match col {
                SelectedColumn::Existing(i) => Some(*i),
                SelectedColumn::Missing(_) => None,
            })
            .collect::<Option<Vec<_>>>()
            .map(|indices| Self { indices, alignment })
    }

    /// Return a new selection that is the inverse of the current one, i.e.
    /// having all indices that are not in current selection wrt alignment.
    ///
    /// This will ignore any duplicated indices.
    pub fn inverse(&self) -> Self {
        Self::new(
            (0..self.alignment)
                .filter(|i| !self.indices.contains(i))
                .collect(),
            self.alignment,
        )
    }

    /// Return the number of indices of the selection
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.indices.len()
    }

    /// Return whether the selection is empty
    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// Sort the selection indices
    #[inline(always)]
    pub fn sort(&mut self) {
        self.indices.sort();
    }

    /// Sort and deduplicate the selection indices
    pub fn sort_and_dedup(&mut self) {
        self.sort();
        self.indices.dedup();
    }

    /// Deduplicate the selection indices, retaining its global order
    pub fn dedup(&mut self) {
        let mut seen = Vec::with_capacity(self.len());

        self.indices.retain(|i| {
            if !seen.contains(i) {
                seen.push(*i);
                true
            } else {
                false
            }
        });
    }

    pub fn has_duplicates(&self) -> bool {
        let mut seen = Vec::with_capacity(self.len());

        for i in self.indices.iter() {
            if !seen.contains(i) {
                seen.push(*i);
            } else {
                return true;
            }
        }

        false
    }

    #[inline]
    pub fn select<'a, 'b, T: 'b + ?Sized>(
        &'a self,
        row: &'b impl Index<usize, Output = T>,
    ) -> impl Iterator<Item = &'b T>
    where
        'a: 'b,
    {
        self.indices.iter().map(|i| &row[*i])
    }

    #[inline(always)]
    pub fn iter(&self) -> IndicesIter<'_> {
        self.indices.iter().copied()
    }

    #[inline]
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut usize> {
        self.indices.iter_mut()
    }

    #[inline]
    pub fn indexed_mask(&self) -> Vec<Option<usize>> {
        let mut mask = vec![None; self.alignment];

        for (j, i) in self.iter().enumerate() {
            if i < self.alignment {
                mask[i] = Some(j);
            }
        }

        mask
    }

    #[inline]
    pub fn mask(&self) -> Vec<bool> {
        let mut mask = vec![false; self.alignment];

        for i in self {
            if i < self.alignment {
                mask[i] = true;
            }
        }

        mask
    }

    #[inline]
    pub fn contains(&self, index: &usize) -> bool {
        self.indices.contains(index)
    }

    #[inline]
    pub fn subtract<T: ContainsIndex>(&mut self, other: T) {
        self.indices.retain(|i| !other.contains_index(i));
    }

    #[inline]
    pub fn into_inner(self) -> Vec<usize> {
        self.indices
    }

    #[inline]
    pub fn as_slice(&self) -> &[usize] {
        &self.indices
    }

    #[inline]
    pub fn push(&mut self, index: usize) {
        self.indices.push(index);
    }

    #[inline]
    pub fn insert(&mut self, pos: usize, index: usize) {
        self.indices.insert(pos, index);
    }
}

impl<'a> IntoIterator for &'a Selection {
    type Item = usize;
    type IntoIter = IndicesIter<'a>;

    #[inline(always)]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl Extend<usize> for Selection {
    #[inline(always)]
    fn extend<I: IntoIterator<Item = usize>>(&mut self, iter: I) {
        self.indices.extend(iter);
    }
}

impl Index<usize> for Selection {
    type Output = usize;

    #[inline(always)]
    fn index(&self, index: usize) -> &Self::Output {
        &self.indices[index]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sort() {
        let mut selection = Selection::new(vec![3, 1, 1, 2, 6, 0], 7);
        selection.sort();

        assert_eq!(selection.into_inner(), &[0, 1, 1, 2, 3, 6]);
    }

    #[test]
    fn test_sort_and_dedup() {
        let mut selection = Selection::new(vec![3, 1, 1, 2, 6, 0], 7);
        selection.sort_and_dedup();

        assert_eq!(selection.into_inner(), &[0, 1, 2, 3, 6]);
    }

    #[test]
    fn test_dedup() {
        let mut selection = Selection::new(vec![3, 1, 1, 2, 6, 0, 1, 3], 7);
        selection.dedup();

        assert_eq!(selection.into_inner(), &[3, 1, 2, 6, 0]);
    }

    #[test]
    fn test_inverse() {
        let selection = Selection::new(vec![0, 2, 4], 6);

        assert_eq!(selection.inverse().into_inner(), &[1, 3, 5]);

        let selection = Selection::new(vec![0, 2, 2, 4, 0], 6);

        assert_eq!(selection.inverse().into_inner(), &[1, 3, 5]);
    }
}
