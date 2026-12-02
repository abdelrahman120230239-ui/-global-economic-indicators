import pytest

from global_indicators.config import YearRange, resolve_years


def test_backfill_and_overlapping_refresh():
    assert resolve_years("backfill", None, 2024) == YearRange(1960, 2024)
    assert resolve_years("refresh", None, 2024) == YearRange(2020, 2024)
    assert resolve_years("refresh", None, 1962) == YearRange(1960, 1962)
    assert resolve_years("refresh", 2010, 2024) == YearRange(2010, 2024)


@pytest.mark.parametrize(("start", "end"), [(1950, 2000), (2020, 2019), (2020, 9999)])
def test_invalid_years(start, end):
    with pytest.raises(ValueError, match="Years must satisfy"):
        YearRange(start, end)
