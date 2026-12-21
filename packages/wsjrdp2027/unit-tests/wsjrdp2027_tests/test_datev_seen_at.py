import datetime

from wsjrdp2027._internal.datev_seen_at import DatevSeen, datev_seen_at_update


def test_update_moves_datev_seen_at_forward_only_without_updated_at():
    seen = DatevSeen(
        "f.csv",
        datetime.datetime(
            2026, 7, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
        ),
        frozenset({"700002", "700001"}),
    )
    query, params = datev_seen_at_update("wsjrdp_personal_accounts", seen)
    assert query.as_string(None) == (
        'UPDATE "wsjrdp_personal_accounts" SET datev_seen_at = %(seen_at)s'
        " WHERE number = ANY(%(numbers)s)"
        " AND (datev_seen_at IS NULL OR datev_seen_at < %(seen_at)s)"
    )
    assert params == {
        "numbers": ["700001", "700002"],
        "seen_at": datetime.datetime(2026, 7, 1, 8, 0),  # noqa: DTZ001
    }
