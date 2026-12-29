"""The detector's city list must match the generator's."""
import pytest

pytest.importorskip("faker")

from generator.producer import CITIES as GEN_CITIES, distance_km as gen_distance  # noqa: E402
from streaming.geo import CITIES, distance_km  # noqa: E402


def test_same_cities_and_coordinates():
    assert {c: (lat, lon) for c, (lat, lon, _) in GEN_CITIES.items()} == CITIES


def test_same_distances():
    for a in CITIES:
        for b in CITIES:
            assert distance_km(a, b) == pytest.approx(gen_distance(a, b))


def test_unknown_city_has_no_distance():
    assert distance_km("Mumbai", "Atlantis") is None
