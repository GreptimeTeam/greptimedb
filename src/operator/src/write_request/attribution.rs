// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use common_meta::error::{Result, UnexpectedSnafu};
use partition::partition::RegionMask;
use session::write_progress::WriteProgress;
use snafu::ensure;

/// Row ownership in payload order, optionally associated with [`WriteProgress`].
/// Kept in process memory and never encoded in an RPC.
#[derive(Clone, Debug, Default)]
pub struct WriteAttribution {
    spans: Vec<(usize, Option<Arc<WriteProgress>>)>,
}

impl WriteAttribution {
    /// Creates an attribution with one ownership span for `rows` rows and an
    /// optional [`WriteProgress`].
    pub fn new(rows: usize, progress: Option<Arc<WriteProgress>>) -> Self {
        Self {
            spans: vec![(rows, progress)],
        }
    }

    /// Appends the ownership spans from `other` after the existing spans.
    pub fn extend(&mut self, other: Self) {
        self.spans.extend(other.spans);
    }

    /// Returns the total number of rows across all ownership spans, including
    /// untracked spans.
    pub fn row_count(&self) -> usize {
        self.spans.iter().map(|(rows, _)| rows).sum()
    }

    /// Returns `true` if any ownership span has an associated [`WriteProgress`].
    pub fn is_tracked(&self) -> bool {
        self.spans.iter().any(|(_, progress)| progress.is_some())
    }

    /// Selects ownership using the exact mask applied to the Arrow payload.
    ///
    /// Returns an error if the row count does not match the mask length. When the
    /// length matches, untracked ownership returns an empty attribution. For
    /// tracked ownership, each span is narrowed to the number of true mask bits
    /// in its slice, and spans with no selected rows are omitted.
    pub fn filter(&self, mask: &RegionMask) -> Result<Self> {
        ensure!(
            self.row_count() == mask.array().len(),
            UnexpectedSnafu {
                err_msg: "Write ownership does not match the partition mask",
            }
        );
        if !self.is_tracked() {
            return Ok(Self::default());
        }
        let mut offset = 0;
        let mut selected = Self::default();
        for (rows, progress) in &self.spans {
            let count = mask.array().slice(offset, *rows).true_count();
            if count > 0 {
                selected.spans.push((count, progress.clone()));
            }
            offset += rows;
        }
        Ok(selected)
    }

    /// Records acknowledged rows for tracked ownership.
    ///
    /// Successful writes must acknowledge every input row, including duplicates,
    /// as Mito's `RegionWriteCtx::push_bulk` does. A partial count cannot
    /// identify owners. Untracked ownership is a no-op. For tracked ownership,
    /// returns an error unless `affected_rows` matches [`Self::row_count`]; on
    /// success, each span with progress advances its [`WriteProgress`].
    pub(crate) fn record(&self, affected_rows: usize) -> Result<()> {
        if !self.is_tracked() {
            return Ok(());
        }
        ensure!(
            affected_rows == self.row_count(),
            UnexpectedSnafu {
                err_msg: format!(
                    "Write affected {affected_rows} rows, expected {}; cannot attribute the result",
                    self.row_count()
                ),
            }
        );
        for (rows, progress) in &self.spans {
            if let Some(progress) = progress {
                progress.add_written(*rows);
            }
        }
        Ok(())
    }

    /// Creates an attribution with one ownership span for `rows` rows, preserving
    /// the owner of the single ownership span in `self`, if any.
    ///
    /// Direct row writes have one owner even when a refreshed route splits them.
    ///
    /// Returns an error when `self` has more than one ownership span.
    pub(crate) fn for_rows(&self, rows: usize) -> Result<Self> {
        ensure!(
            self.spans.len() <= 1,
            UnexpectedSnafu {
                err_msg: "Cannot repartition shared ownership without a row mask",
            }
        );
        Ok(Self::new(
            rows,
            self.spans.first().and_then(|(_, p)| p.clone()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use datatypes::arrow::array::BooleanArray;

    use super::*;

    #[test]
    fn ownership_survives_filtering_and_repartition() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut owners = WriteAttribution::new(3, Some(first.clone()));
        owners.extend(WriteAttribution::new(2, Some(second.clone())));
        let initial = owners
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, false, true, false, true]),
                3,
            ))
            .unwrap();
        let retry = initial
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, true, true]),
                2,
            ))
            .unwrap();
        assert!(retry.record(1).is_err());
        assert_eq!(first.written(), 0);
        retry.record(2).unwrap();
        assert_eq!(first.written(), 1);
        assert_eq!(second.written(), 1);
        assert!(owners.for_rows(5).is_err());
        assert!(
            owners
                .filter(&RegionMask::new(BooleanArray::from(vec![true]), 1))
                .is_err()
        );
    }

    #[test]
    fn test_filter_drops_unselected_owner_spans() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());

        let mut attribution = WriteAttribution::new(2, Some(first.clone()));
        attribution.extend(WriteAttribution::new(2, Some(second.clone())));

        let filtered = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, true, false, false]),
                2,
            ))
            .unwrap();

        assert_eq!(filtered.spans.len(), 1);
        assert_eq!(filtered.row_count(), 2);
        assert_eq!(attribution.row_count(), 4);

        filtered.record(2).unwrap();

        assert_eq!(first.written(), 2);
        assert_eq!(second.written(), 0);
    }

    #[test]
    fn test_mixed_tracked_and_untracked_spans_keep_their_ownership() {
        let owner_a = Arc::new(WriteProgress::default());
        let owner_b = Arc::new(WriteProgress::default());

        let mut attribution = WriteAttribution::new(2, Some(owner_a.clone()));
        attribution.extend(WriteAttribution::new(3, None));
        attribution.extend(WriteAttribution::new(1, Some(owner_b.clone())));

        let filtered = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, true, false, true, false, true]),
                3,
            ))
            .unwrap();

        assert_eq!(filtered.row_count(), 3);
        assert_eq!(attribution.row_count(), 6);
        assert_eq!(filtered.spans.len(), 3);

        assert_eq!(filtered.spans[0].0, 1);
        assert!(Arc::ptr_eq(filtered.spans[0].1.as_ref().unwrap(), &owner_a));
        assert_eq!(filtered.spans[1].0, 1);
        assert!(filtered.spans[1].1.is_none());
        assert_eq!(filtered.spans[2].0, 1);
        assert!(Arc::ptr_eq(filtered.spans[2].1.as_ref().unwrap(), &owner_b));

        assert!(filtered.record(2).is_err());
        assert_eq!(owner_a.written(), 0);
        assert_eq!(owner_b.written(), 0);

        filtered.record(3).unwrap();

        assert_eq!(owner_a.written(), 1);
        assert_eq!(owner_b.written(), 1);
    }

    #[test]
    fn test_for_rows_preserves_single_owner() {
        let owner = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(owner.clone()));

        let rebuilt = attribution.for_rows(3).unwrap();

        assert_eq!(rebuilt.row_count(), 3);
        assert!(rebuilt.is_tracked());
        assert_eq!(attribution.row_count(), 5);

        rebuilt.record(3).unwrap();
        assert_eq!(owner.written(), 3);
    }

    #[test]
    fn test_for_rows_preserves_untracked_ownership() {
        let attribution = WriteAttribution::default();
        let rebuilt = attribution.for_rows(3).unwrap();
        assert_eq!(rebuilt.row_count(), 3);
        assert!(!rebuilt.is_tracked());
        rebuilt.record(3).unwrap();

        let attribution = WriteAttribution::new(5, None);
        let rebuilt = attribution.for_rows(3).unwrap();
        assert_eq!(rebuilt.row_count(), 3);
        assert!(!rebuilt.is_tracked());
        rebuilt.record(3).unwrap();
        assert_eq!(attribution.row_count(), 5);
    }

    #[test]
    fn test_untracked_record_accepts_any_row_count() {
        let attribution = WriteAttribution::new(5, None);

        assert!(attribution.record(0).is_ok());
        assert!(attribution.record(3).is_ok());
        assert!(attribution.record(5).is_ok());
        assert!(attribution.record(usize::MAX).is_ok());
    }

    #[test]
    fn test_filter_returns_empty_for_untracked_attribution() {
        let attribution = WriteAttribution::new(3, None);

        let filtered = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, false, true]),
                2,
            ))
            .unwrap();

        assert!(!filtered.is_tracked());
        assert_eq!(filtered.row_count(), 0);
        assert!(
            attribution
                .filter(&RegionMask::new(BooleanArray::from(vec![true]), 1))
                .is_err()
        );
    }

    #[test]
    fn test_clone_shares_write_progress() {
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(progress.clone()));
        let cloned = attribution.clone();

        cloned.record(5).unwrap();
        assert_eq!(progress.written(), 5);

        attribution.record(5).unwrap();
        assert_eq!(progress.written(), 10);
    }

    #[test]
    fn test_filter_returns_empty_for_all_false_mask() {
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(3, Some(progress.clone()));

        let filtered = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, false, false]),
                0,
            ))
            .unwrap();

        assert_eq!(filtered.row_count(), 0);
        assert!(!filtered.is_tracked());

        filtered.record(0).unwrap();
        assert_eq!(progress.written(), 0);
    }
}
