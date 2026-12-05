from datetime import date

import pytest

from flights_pipeline.sources import open_meteo as om

VARS = ("temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "wind_gusts_10m", "cloud_cover")
ATL = om.Airport("ATL", 33.64, -84.43)
ORD = om.Airport("ORD", 41.98, -87.90)


def test_weight_one_airport_full_year():
    # max(1, 6/10) = 1 -> 365/14 ≈ 26,07 (la fórmula literal de la consigna da ≈15,6)
    assert om.request_weight(1, 365, 6) == pytest.approx(365 / 14)


def test_weight_short_request_counts_as_one():
    assert om.request_weight(1, 7, 3) == 1


def test_weight_many_variables():
    assert om.request_weight(2, 14, 20) == pytest.approx(4)


def test_month_periods_cover_range_exactly():
    periods = om.month_periods(date(2015, 1, 15), date(2015, 3, 10))
    assert periods == [
        (date(2015, 1, 15), date(2015, 1, 31)),
        (date(2015, 2, 1), date(2015, 2, 28)),
        (date(2015, 3, 1), date(2015, 3, 10)),
    ]


def test_full_year_has_12_periods():
    periods = om.month_periods(date(2015, 1, 1), date(2015, 12, 31))
    assert len(periods) == 12
    assert sum((e - s).days + 1 for s, e in periods) == 365


def test_plan_groups_airports_and_skips_loaded():
    airports = [om.Airport(f"A{i:02d}", 30.0, -90.0) for i in range(25)]
    loaded = {("A00", date(2015, 1, 1), date(2015, 1, 31))}
    plan = om.plan_requests(airports, date(2015, 1, 1), date(2015, 2, 28), VARS, 10, loaded)
    jan = [r for r in plan if r.start_date.month == 1]
    feb = [r for r in plan if r.start_date.month == 2]
    assert [len(r.airports) for r in jan] == [10, 10, 4]
    assert [len(r.airports) for r in feb] == [10, 10, 5]
    assert "A00" not in {a.code for r in jan for a in r.airports}


def test_plan_full_year_50_airports_fits_daily_quota():
    airports = [om.Airport(f"A{i:02d}", 30.0, -90.0) for i in range(50)]
    plan = om.plan_requests(airports, date(2015, 1, 1), date(2015, 12, 31), VARS, 10)
    assert len(plan) == 60
    assert om.total_weight(plan) < 10_000 / 2


def test_request_params():
    req = om.WeatherRequest((ATL, ORD), date(2015, 1, 1), date(2015, 1, 31), VARS)
    params = req.params()
    assert params["latitude"] == "33.6400,41.9800"
    assert params["longitude"] == "-84.4300,-87.9000"
    assert params["hourly"] == ",".join(VARS)
    assert params["timezone"] == "auto"


def test_split_response_single_and_multi():
    one = {"hourly": {"time": []}}
    assert om.split_response(one, [ATL]) == [(ATL, one)]
    two = [{"hourly": {"time": ["a"]}}, {"hourly": {"time": ["b"]}}]
    assert [a.code for a, _ in om.split_response(two, [ATL, ORD])] == ["ATL", "ORD"]


def test_split_response_rejects_mismatch():
    with pytest.raises(ValueError):
        om.split_response([{"hourly": {}}], [ATL, ORD])
    with pytest.raises(ValueError):
        om.split_response({"error": True, "reason": "x"}, [ATL])


def test_rate_limiter_waits_when_minute_budget_is_used():
    now = [0.0]
    slept = []

    def sleep(s):
        slept.append(s)
        now[0] += s

    limiter = om.WeightRateLimiter(100, clock=lambda: now[0], sleep=sleep)
    limiter.acquire(60)
    limiter.acquire(30)
    assert slept == []
    limiter.acquire(30)  # 120 > 100: espera a que salga la primera de la ventana
    assert len(slept) == 1 and slept[0] >= 60
