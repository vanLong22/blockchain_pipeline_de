import pytest

from ops.record_run import row_drop_exceeds_threshold, rows_dropped_percent


def test_rows_dropped_percent_calculates_loss_from_input_rows():
    assert rows_dropped_percent(200, 150) == 25.0


def test_rows_dropped_percent_is_zero_for_empty_or_non_dropping_runs():
    assert rows_dropped_percent(0, 0) == 0.0
    assert rows_dropped_percent(100, 100) == 0.0
    assert rows_dropped_percent(100, 120) == 0.0


def test_row_drop_alert_fires_only_when_drop_is_over_threshold():
    assert row_drop_exceeds_threshold(200, 150, 20.0)
    assert not row_drop_exceeds_threshold(200, 160, 20.0)


@pytest.mark.parametrize("threshold", [-0.1, 100.1])
def test_row_drop_threshold_must_be_between_zero_and_one_hundred(threshold):
    with pytest.raises(ValueError, match="between 0 and 100"):
        row_drop_exceeds_threshold(100, 50, threshold)
