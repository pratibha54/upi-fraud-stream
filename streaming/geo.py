"""City coordinates for the IMPOSSIBLE_TRAVEL rule.

The same 16 cities as generator/producer.py. They are kept separately so the Spark
job does not depend on the generator (tests/test_geo.py checks that both lists agree).
"""
from __future__ import annotations

import math
from typing import Optional

CITIES = {
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.7041, 77.1025),
    "Bengaluru": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867),
    "Chennai": (13.0827, 80.2707),
    "Kolkata": (22.5726, 88.3639),
    "Pune": (18.5204, 73.8567),
    "Ahmedabad": (23.0225, 72.5714),
    "Jaipur": (26.9124, 75.7873),
    "Lucknow": (26.8467, 80.9462),
    "Chandigarh": (30.7333, 76.7794),
    "Indore": (22.7196, 75.8577),
    "Bhopal": (23.2599, 77.4126),
    "Patna": (25.5941, 85.1376),
    "Kochi": (9.9312, 76.2673),
    "Guwahati": (26.1445, 91.7362),
}


def distance_km(city_a: str, city_b: str) -> Optional[float]:
    """Great-circle distance in km, or None if either city is unknown."""
    if city_a == city_b:
        return 0.0
    if city_a not in CITIES or city_b not in CITIES:
        return None
    (lat1, lon1), (lat2, lon2) = CITIES[city_a], CITIES[city_b]
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))
