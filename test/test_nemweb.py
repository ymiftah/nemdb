from datetime import datetime, timedelta

import pytest

from nemdb.config import config
from nemdb.nemweb.dbloader import NEMWEBManager


def __select_date():
    date = datetime.today() - timedelta(days=31)  # at least check a month before
    return date.year, date.month, date.day


@pytest.mark.network
@pytest.mark.parametrize(
    "date",
    [
        (2024, 1, 1),
        (2023, 10, 1),
        (*__select_date(),),
    ],
)
def test_db_dispatch_load(date, tmp_path):
    config.cache_dir = tmp_path
    year, month, _ = date

    pds = NEMWEBManager()
    pds.DISPATCHLOAD.add_data(year, month)
    assert pds.DISPATCHLOAD.scan().head().collect().shape[0] > 0
