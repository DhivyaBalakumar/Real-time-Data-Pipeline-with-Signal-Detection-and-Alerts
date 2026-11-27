import math

import pytest

from signalpipe.config import JoinConfig
from signalpipe.join import CarbonJoiner


def test_as_of_join_picks_latest_reading_at_or_before_event(event_factory, carbon_factory):
    j = CarbonJoiner()
    j.update_carbon(carbon_factory(1000, 100))
    j.update_carbon(carbon_factory(2000, 200))
    j.update_carbon(carbon_factory(3000, 300))

    assert j.enrich(event_factory(1500)).intensity_g_per_kwh == 100
    assert j.enrich(event_factory(2000)).intensity_g_per_kwh == 200  # exact match counts
    assert j.enrich(event_factory(9999)).intensity_g_per_kwh == 300


def test_out_of_order_carbon_is_inserted_in_time_order(event_factory, carbon_factory):
    j = CarbonJoiner()
    j.update_carbon(carbon_factory(1000, 100))
    j.update_carbon(carbon_factory(3000, 300))
    j.update_carbon(carbon_factory(2000, 200))  # arrives late
    assert j.enrich(event_factory(2500)).intensity_g_per_kwh == 200


def test_republished_period_replaces_previous_value(event_factory, carbon_factory):
    j = CarbonJoiner()
    j.update_carbon(carbon_factory(1000, 100))  # forecast
    j.update_carbon(carbon_factory(1000, 120))  # actual for the same half hour
    assert j.enrich(event_factory(1100)).intensity_g_per_kwh == 120
    assert j.recent_intensities("GB") == [120]


def test_regions_do_not_mix(event_factory, carbon_factory):
    j = CarbonJoiner()
    j.update_carbon(carbon_factory(1000, 100, region="GB"))
    j.update_carbon(carbon_factory(1000, 700, region="IN-SO"))
    assert j.enrich(event_factory(1100, region="IN-SO")).intensity_g_per_kwh == 700


def test_missing_carbon_falls_back_to_default_and_is_flagged(event_factory):
    j = CarbonJoiner(JoinConfig(default_intensity_g_per_kwh=450))
    e = j.enrich(event_factory(1000))
    assert e.intensity_g_per_kwh == 450
    assert e.carbon_stale and math.isinf(e.carbon_age_s)


def test_stale_reading_is_flagged(event_factory, carbon_factory):
    j = CarbonJoiner(JoinConfig(max_carbon_staleness_s=600))
    j.update_carbon(carbon_factory(1000, 100))
    assert not j.enrich(event_factory(1500)).carbon_stale
    assert j.enrich(event_factory(1700, workload="other")).carbon_stale


def test_energy_and_emissions(event_factory, carbon_factory):
    j = CarbonJoiner()
    j.update_carbon(carbon_factory(0, 500))  # 500 g/kWh
    first = j.enrich(event_factory(10, power=360))
    assert first.energy_kwh == 0  # nothing to bill on the first sample
    second = j.enrich(event_factory(20, power=360))  # 360 W for 10 s
    assert second.interval_s == 10
    assert second.energy_kwh == pytest.approx(360 * 10 / 3_600_000)
    assert second.emissions_g == pytest.approx(second.energy_kwh * 500)
    assert second.emissions_rate_g_per_h == pytest.approx(0.36 * 500)  # 180 g/h


def test_gap_is_capped_so_outages_dont_create_fake_energy(event_factory, carbon_factory):
    j = CarbonJoiner(JoinConfig(max_interval_s=60))
    j.update_carbon(carbon_factory(0, 100))
    j.enrich(event_factory(0))
    assert j.enrich(event_factory(3600)).interval_s == 60
