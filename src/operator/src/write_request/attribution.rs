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

/// Row ownership in payload order. Kept in process memory, never encoded in an RPC.
#[derive(Clone, Debug, Default)]
pub struct WriteAttribution {
    spans: Vec<(usize, Option<Arc<WriteProgress>>)>,
}

impl WriteAttribution {
    /// Creates one span covering `rows` payload rows, owned by `progress`.
    /// The span is untracked when no progress owner is supplied.
    pub fn new(rows: usize, progress: Option<Arc<WriteProgress>>) -> Self {
        Self {
            spans: vec![(rows, progress)],
        }
    }

    /// Appends another attribution's spans after this one.
    pub fn extend(&mut self, other: Self) {
        self.spans.extend(other.spans);
    }

    /// Returns the total number of rows this attribution covers.
    ///
    /// This is a convenience accessor that does not report overflow. If the
    /// span counts exceed `usize`, the result depends on the build's
    /// overflow-checks configuration and is not guaranteed by this API. Use
    /// [`Self::try_row_count`] on paths that must reject such an attribution.
    pub fn row_count(&self) -> usize {
        self.spans.iter().map(|(rows, _)| rows).sum()
    }

    /// Returns the total number of rows this attribution covers.
    ///
    /// The sum is checked: a span vector whose counts exceed `usize` returns
    /// an error instead of relying on the build's overflow-checks behavior.
    pub fn try_row_count(&self) -> Result<usize> {
        let mut row_count = 0usize;
        for (rows, _) in &self.spans {
            let Some(next) = row_count.checked_add(*rows) else {
                return UnexpectedSnafu {
                    err_msg: "Write attribution row count overflows",
                }
                .fail();
            };
            row_count = next;
        }
        Ok(row_count)
    }

    /// Returns whether any span carries a progress owner.
    pub fn is_tracked(&self) -> bool {
        self.spans.iter().any(|(_, progress)| progress.is_some())
    }

    /// Selects ownership using the exact mask applied to the Arrow payload.
    pub fn filter(&self, mask: &RegionMask) -> Result<Self> {
        let row_count = self.try_row_count()?;
        ensure!(
            row_count == mask.array().len(),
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
    /// returns an error unless `affected_rows` matches the checked total from
    /// [`Self::try_row_count`]; on success, each span with progress advances
    /// its [`WriteProgress`].
    pub(crate) fn record(&self, affected_rows: usize) -> Result<()> {
        if !self.is_tracked() {
            return Ok(());
        }
        let row_count = self.try_row_count()?;
        ensure!(
            affected_rows == row_count,
            UnexpectedSnafu {
                err_msg: format!(
                    "Write affected {affected_rows} rows, expected {row_count}; cannot attribute the result"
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

    /// Rebuilds the attribution for `rows` payload rows when the source spans
    /// have a single consistent owner.
    ///
    /// The rebuilt attribution covers `rows` rows. Direct row writes have one
    /// owner even when a refreshed route splits them. Zero-row spans do not
    /// participate in owner selection. Untracked attributions and those with no
    /// non-empty tracked span rebuild as untracked. Non-empty tracked spans may
    /// share the same [`WriteProgress`] owner.
    ///
    /// Returns an error when non-empty spans have different owners, mix tracked
    /// and untracked ownership, or the tracked row count overflows.
    pub(crate) fn for_rows(&self, rows: usize) -> Result<Self> {
        // Without an owner there is no progress to attribute and the source
        // totals are never used, so empty and untracked attributions rebuild
        // untracked without a row-count check.
        if !self.is_tracked() {
            return Ok(Self::new(rows, None));
        }
        // A tracked source must describe one owner. Checked arithmetic keeps
        // an undefined total from reaching an acknowledgement path.
        self.try_row_count()?;
        let mut owner: Option<&Arc<WriteProgress>> = None;
        let mut has_untracked = false;
        // Zero-row spans cover no payload rows, so they neither establish an
        // owner nor conflict with the ownership of any non-zero span.
        for (span_rows, progress) in &self.spans {
            if *span_rows == 0 {
                continue;
            }
            match progress {
                Some(progress) => {
                    ensure!(
                        !has_untracked,
                        UnexpectedSnafu {
                            err_msg: "Cannot repartition mixed ownership without a row mask",
                        }
                    );
                    match owner {
                        Some(current) => {
                            ensure!(
                                Arc::ptr_eq(current, progress),
                                UnexpectedSnafu {
                                    err_msg: "Cannot repartition mixed ownership without a row mask",
                                }
                            );
                        }
                        None => owner = Some(progress),
                    }
                }
                None => {
                    ensure!(
                        owner.is_none(),
                        UnexpectedSnafu {
                            err_msg: "Cannot repartition mixed ownership without a row mask",
                        }
                    );
                    has_untracked = true;
                }
            }
        }
        Ok(Self::new(rows, owner.cloned()))
    }
}

#[cfg(test)]
mod tests {
    use datatypes::arrow::array::BooleanArray;

    use super::*;

    #[test]
    fn test_attribution_children_record_their_own_rows() {
        let progress = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(Arc::clone(&progress)));
        let first = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![true, false, true, true, false]),
                3,
            ))
            .unwrap();
        let second = attribution
            .filter(&RegionMask::new(
                BooleanArray::from(vec![false, true, false, false, true]),
                2,
            ))
            .unwrap();

        // Each child covers exactly the rows its mask selected.
        assert_eq!(first.row_count(), 3);
        assert_eq!(second.row_count(), 2);
        assert!(first.is_tracked());
        assert!(second.is_tracked());

        // A child acknowledges only its own rows, and the original owner
        // accumulates both acknowledgements.
        first.record(3).unwrap();
        assert_eq!(progress.written(), 3);
        second.record(2).unwrap();
        assert_eq!(progress.written(), 5);
    }

    #[test]
    fn test_for_rows_keeps_untracked_attribution_untracked() {
        let empty = WriteAttribution::default();
        let rebuilt = empty.for_rows(3).unwrap();
        assert_eq!(rebuilt.row_count(), 3);
        assert!(!rebuilt.is_tracked());
        rebuilt.record(3).unwrap();

        let single = WriteAttribution::new(5, None);
        let rebuilt = single.for_rows(3).unwrap();
        assert_eq!(rebuilt.row_count(), 3);
        assert!(!rebuilt.is_tracked());
        rebuilt.record(3).unwrap();
        assert_eq!(single.row_count(), 5);

        // Untracked spans may be several; the rebuilt attribution is
        // untracked and uses the rebuilt row count.
        let mut untracked = WriteAttribution::new(2, None);
        untracked.extend(WriteAttribution::new(3, None));
        let rebuilt = untracked.for_rows(4).unwrap();
        assert_eq!(rebuilt.row_count(), 4);
        assert!(!rebuilt.is_tracked());
        assert_eq!(untracked.row_count(), 5);
        assert_eq!(untracked.spans.len(), 2);

        // Untracked sources are not row-count validated, so an overflowing
        // span vector rebuilds untracked instead of failing.
        let mut overflow = WriteAttribution::new(usize::MAX, None);
        overflow.extend(WriteAttribution::new(1, None));
        let rebuilt = overflow.for_rows(2).unwrap();
        assert_eq!(rebuilt.row_count(), 2);
        assert!(!rebuilt.is_tracked());
        let error = overflow.try_row_count().unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(overflow.spans.len(), 2);
        assert_eq!(overflow.spans[0].0, usize::MAX);
        assert_eq!(overflow.spans[1].0, 1);
        assert!(
            overflow
                .spans
                .iter()
                .all(|(_, progress)| progress.is_none())
        );
    }

    #[test]
    fn test_for_rows_ignores_zero_row_untracked_span_before_tracked() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(0, None);
        attribution.extend(WriteAttribution::new(3, Some(Arc::clone(&owner))));

        let rebuilt = attribution.for_rows(2).unwrap();

        assert_eq!(rebuilt.row_count(), 2);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(attribution.row_count(), 3);
        assert_eq!(attribution.spans.len(), 2);
        assert!(attribution.spans[0].1.is_none());

        rebuilt.record(2).unwrap();
        assert_eq!(owner.written(), 2);
    }

    #[test]
    fn test_for_rows_ignores_zero_row_untracked_span_after_tracked() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(3, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(0, None));

        let rebuilt = attribution.for_rows(2).unwrap();

        assert_eq!(rebuilt.row_count(), 2);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(attribution.row_count(), 3);
        assert_eq!(attribution.spans.len(), 2);
        assert!(attribution.spans[1].1.is_none());

        rebuilt.record(2).unwrap();
        assert_eq!(owner.written(), 2);
    }

    #[test]
    fn test_for_rows_ignores_zero_row_span_with_different_owner() {
        let owner = Arc::new(WriteProgress::default());
        let zero_owner = Arc::new(WriteProgress::default());

        let mut before = WriteAttribution::new(0, Some(Arc::clone(&zero_owner)));
        before.extend(WriteAttribution::new(3, Some(Arc::clone(&owner))));
        let rebuilt = before.for_rows(2).unwrap();

        assert_eq!(rebuilt.row_count(), 2);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(before.row_count(), 3);
        assert_eq!(before.spans.len(), 2);
        assert!(Arc::ptr_eq(
            before.spans[0].1.as_ref().unwrap(),
            &zero_owner
        ));
        rebuilt.record(2).unwrap();
        assert_eq!(owner.written(), 2);
        assert_eq!(zero_owner.written(), 0);

        let mut after = WriteAttribution::new(3, Some(Arc::clone(&owner)));
        after.extend(WriteAttribution::new(0, Some(Arc::clone(&zero_owner))));
        let rebuilt = after.for_rows(1).unwrap();

        assert_eq!(rebuilt.row_count(), 1);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(after.row_count(), 3);
        assert_eq!(after.spans.len(), 2);
        assert!(Arc::ptr_eq(after.spans[1].1.as_ref().unwrap(), &zero_owner));
        rebuilt.record(1).unwrap();
        assert_eq!(owner.written(), 3);
        assert_eq!(zero_owner.written(), 0);
    }

    #[test]
    fn test_for_rows_with_only_zero_length_spans_rebuilds_untracked() {
        // Defensive boundary: the source attribution has no payload rows, so
        // rebuilding it for new rows must not attribute them to an owner
        // carried only by empty spans. Normal routing does not turn zero-row
        // input into a non-zero-row request.
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(0, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(0, None));
        attribution.extend(WriteAttribution::new(0, Some(Arc::clone(&owner))));
        assert!(attribution.is_tracked());
        assert_eq!(attribution.row_count(), 0);
        assert_eq!(attribution.spans.len(), 3);

        let rebuilt = attribution.for_rows(4).unwrap();

        assert_eq!(rebuilt.row_count(), 4);
        assert!(!rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(rebuilt.spans[0].1.is_none());
        assert_eq!(attribution.row_count(), 0);
        assert_eq!(attribution.spans.len(), 3);
        assert!(attribution.is_tracked());

        rebuilt.record(4).unwrap();
        assert_eq!(owner.written(), 0);

        let mut untracked = WriteAttribution::new(0, None);
        untracked.extend(WriteAttribution::new(0, None));
        let rebuilt = untracked.for_rows(5).unwrap();
        assert_eq!(rebuilt.row_count(), 5);
        assert!(!rebuilt.is_tracked());
        assert_eq!(untracked.row_count(), 0);
        assert_eq!(untracked.spans.len(), 2);
    }

    #[test]
    fn test_for_rows_accepts_multiple_spans_with_one_owner() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(3, Some(Arc::clone(&owner))));

        let rebuilt = attribution.for_rows(4).unwrap();

        // Several source spans collapse into one span for their shared owner.
        assert_eq!(rebuilt.row_count(), 4);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(attribution.row_count(), 5);
        assert_eq!(attribution.spans.len(), 2);

        rebuilt.record(4).unwrap();
        assert_eq!(owner.written(), 4);
    }

    #[test]
    fn test_for_rows_rejects_different_owners() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&first)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&second))));

        let error = attribution.for_rows(3).unwrap_err();

        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.row_count(), 3);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &first
        ));
        assert!(Arc::ptr_eq(
            attribution.spans[1].1.as_ref().unwrap(),
            &second
        ));
    }

    #[test]
    fn test_for_rows_rejects_mixed_tracked_and_untracked_spans() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(3, None));

        let error = attribution.for_rows(5).unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(owner.written(), 0);
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.row_count(), 5);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &owner
        ));
        assert!(attribution.spans[1].1.is_none());

        // An untracked span before the tracked one is rejected the same way.
        let mut untracked_first = WriteAttribution::new(3, None);
        untracked_first.extend(WriteAttribution::new(2, Some(Arc::clone(&owner))));
        let error = untracked_first.for_rows(5).unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(owner.written(), 0);
        assert_eq!(untracked_first.spans.len(), 2);
        assert_eq!(untracked_first.row_count(), 5);
        assert!(untracked_first.spans[0].1.is_none());
        assert!(Arc::ptr_eq(
            untracked_first.spans[1].1.as_ref().unwrap(),
            &owner
        ));
    }

    #[test]
    fn test_for_rows_rejects_overflowing_tracked_attribution() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&owner))));

        let error = attribution.for_rows(3).unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(owner.written(), 0);
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.spans[0].0, usize::MAX);
        assert_eq!(attribution.spans[1].0, 1);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &owner
        ));
        assert!(Arc::ptr_eq(
            attribution.spans[1].1.as_ref().unwrap(),
            &owner
        ));
    }

    #[test]
    fn test_untracked_record_accepts_any_row_count() {
        // There is no owner to advance, so the count is never reconciled.
        let untracked = WriteAttribution::new(5, None);
        assert!(untracked.record(0).is_ok());
        assert!(untracked.record(3).is_ok());
        assert!(untracked.record(5).is_ok());
        assert!(untracked.record(usize::MAX).is_ok());

        // Untracked spans are not aggregated for progress, so an overflow
        // does not reject the acknowledgement.
        let mut overflow = WriteAttribution::new(usize::MAX, None);
        overflow.extend(WriteAttribution::new(1, None));
        assert!(overflow.record(0).is_ok());
    }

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
        // Two tracked rows, then three rows without an owner, then one tracked
        // row, appended as separate spans.
        let mut attribution = WriteAttribution::new(2, Some(Arc::clone(&owner_a)));
        attribution.extend(WriteAttribution::new(3, None));
        attribution.extend(WriteAttribution::new(1, Some(Arc::clone(&owner_b))));

        // `extend` concatenates spans without merging or retagging them.
        assert_eq!(attribution.row_count(), 6, "mixed attribution row count");
        assert!(attribution.is_tracked());
        assert_eq!(
            attribution.spans.len(),
            3,
            "extend must keep one span per source"
        );
        assert_eq!(attribution.spans[0].0, 2);
        assert!(
            Arc::ptr_eq(attribution.spans[0].1.as_ref().unwrap(), &owner_a),
            "first span must stay owned by owner A"
        );
        assert!(
            attribution.spans[1].1.is_none(),
            "the middle span must stay untracked"
        );
        assert_eq!(attribution.spans[2].0, 1);
        assert!(
            Arc::ptr_eq(attribution.spans[2].1.as_ref().unwrap(), &owner_b),
            "last span must stay owned by owner B"
        );

        // The mask selects the second row of owner A, the middle row of the
        // untracked span, and the only row of owner B, so no span is selected
        // as a whole.
        let mask = RegionMask::new(
            BooleanArray::from(vec![false, true, false, true, false, true]),
            2,
        );
        let selected = attribution.filter(&mask).unwrap();

        // Filtering keeps exactly the rows the mask selected, with the same
        // owners and no double counting.
        assert_eq!(
            selected.row_count(),
            mask.array().true_count(),
            "filtered row count must equal the selected rows"
        );
        assert_eq!(selected.spans.len(), 3, "one span per surviving owner run");
        assert_eq!(selected.spans[0].0, 1, "owner A keeps its selected row");
        assert!(
            Arc::ptr_eq(selected.spans[0].1.as_ref().unwrap(), &owner_a),
            "owner A must not be replaced or misattributed"
        );
        assert_eq!(selected.spans[1].0, 1);
        assert!(
            selected.spans[1].1.is_none(),
            "selected untracked rows must stay untracked"
        );
        assert_eq!(selected.spans[2].0, 1, "owner B keeps its selected row");
        assert!(
            Arc::ptr_eq(selected.spans[2].1.as_ref().unwrap(), &owner_b),
            "owner B must not be replaced or misattributed"
        );
        assert_eq!(
            attribution.row_count(),
            6,
            "filtering must leave the source attribution unchanged"
        );

        // Recording the selected attribution advances each owner by its own
        // selected rows only; the untracked row is acknowledged but has no
        // owner to advance.
        selected.record(3).unwrap();
        assert_eq!(
            owner_a.written(),
            1,
            "owner A must advance by its selected rows"
        );
        assert_eq!(
            owner_b.written(),
            1,
            "owner B must advance by its selected rows"
        );
        assert_eq!(
            owner_a.written() + owner_b.written(),
            2,
            "the untracked row must not be attributed to any owner"
        );

        // A mismatched acknowledgement is rejected before any owner advances.
        let error = selected.record(2).unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error for a mismatched acknowledgement: {error}"
        );
        assert_eq!(
            owner_a.written(),
            1,
            "owner A must keep its progress after a rejected record"
        );
        assert_eq!(
            owner_b.written(),
            1,
            "owner B must keep its progress after a rejected record"
        );
    }

    #[test]
    fn test_for_rows_preserves_single_owner() {
        let owner = Arc::new(WriteProgress::default());
        let attribution = WriteAttribution::new(5, Some(Arc::clone(&owner)));

        let rebuilt = attribution.for_rows(3).unwrap();

        assert_eq!(rebuilt.row_count(), 3);
        assert!(rebuilt.is_tracked());
        assert_eq!(rebuilt.spans.len(), 1);
        assert!(Arc::ptr_eq(rebuilt.spans[0].1.as_ref().unwrap(), &owner));
        assert_eq!(attribution.row_count(), 5);
        assert_eq!(attribution.spans.len(), 1);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &owner
        ));

        rebuilt.record(3).unwrap();
        assert_eq!(owner.written(), 3);
        assert_eq!(rebuilt.row_count(), 3);
        assert_eq!(attribution.row_count(), 5);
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
    fn test_try_row_count_rejects_span_overflow() {
        let mut attribution = WriteAttribution::new(usize::MAX, None);
        attribution.extend(WriteAttribution::new(1, None));

        // Each span fits in `usize`, but their sum does not.
        let error = attribution.try_row_count().unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.spans[0].0, usize::MAX);
        assert_eq!(attribution.spans[1].0, 1);
    }

    #[test]
    fn test_filter_rejects_overflowing_attribution() {
        let owner = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(Arc::clone(&owner)));
        attribution.extend(WriteAttribution::new(1, None));

        // The overflowing total is rejected before any span indexes the mask.
        let error = attribution
            .filter(&RegionMask::new(BooleanArray::from(vec![true, false]), 1))
            .unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(owner.written(), 0);
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.spans[0].0, usize::MAX);
        assert_eq!(attribution.spans[1].0, 1);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &owner
        ));
        assert!(attribution.spans[1].1.is_none());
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

    #[test]
    fn test_record_rejects_overflowing_attribution_without_advancing_progress() {
        let first = Arc::new(WriteProgress::default());
        let second = Arc::new(WriteProgress::default());
        let mut attribution = WriteAttribution::new(usize::MAX, Some(first.clone()));
        attribution.extend(WriteAttribution::new(1, Some(second.clone())));

        let error = attribution.record(0).unwrap_err();
        assert!(
            matches!(error, common_meta::error::Error::Unexpected { .. }),
            "unexpected error: {error}"
        );
        assert_eq!(first.written(), 0);
        assert_eq!(second.written(), 0);
        assert_eq!(attribution.spans.len(), 2);
        assert_eq!(attribution.spans[0].0, usize::MAX);
        assert_eq!(attribution.spans[1].0, 1);
        assert!(Arc::ptr_eq(
            attribution.spans[0].1.as_ref().unwrap(),
            &first
        ));
        assert!(Arc::ptr_eq(
            attribution.spans[1].1.as_ref().unwrap(),
            &second
        ));
    }
}
