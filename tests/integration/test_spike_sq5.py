"""SQ-5: does re-running the same MERGE with the same input leave the table identical?"""

import pytest

from gridcarbon.config import Settings

from .spike_support import (
    CHANGES,
    INITIAL,
    MERGED,
    create_with_rows,
    merge,
    open_table,
    read_rows,
)

pytestmark = pytest.mark.integration


def test_rerunning_a_merge_changes_nothing(spike_table: str, settings: Settings) -> None:
    create_with_rows(spike_table, settings, INITIAL)
    merge(spike_table, settings, CHANGES)
    first_rows = read_rows(spike_table, settings)
    first = open_table(spike_table, settings)

    metrics = merge(spike_table, settings, CHANGES)

    second = open_table(spike_table, settings)
    assert read_rows(spike_table, settings) == first_rows == MERGED
    for name in (
        "num_target_rows_inserted",
        "num_target_rows_updated",
        "num_target_rows_deleted",
        "num_target_files_added",
        "num_target_files_removed",
    ):
        assert metrics[name] == 0, name
    # delta-rs writes no commit at all, and the same data files stay live.
    assert second.version() == first.version() == 2
    assert sorted(second.file_uris()) == sorted(first.file_uris())


def test_merge_without_a_change_predicate_rewrites_identical_rows(
    spike_table: str, settings: Settings
) -> None:
    """Why `ONLY_CHANGED_ROWS` is required: equal contents, but a new data change."""
    create_with_rows(spike_table, settings, INITIAL)
    merge(spike_table, settings, CHANGES)
    first = open_table(spike_table, settings)

    metrics = merge(spike_table, settings, CHANGES, update_when=None)

    second = open_table(spike_table, settings)
    assert read_rows(spike_table, settings) == MERGED
    assert metrics["num_target_rows_updated"] == len(CHANGES)
    assert second.version() == first.version() + 1
    assert set(second.file_uris()).isdisjoint(first.file_uris())
