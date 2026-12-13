import unittest
from datetime import date

import pyarrow as pa

from tubes_features import build_features


class Features(unittest.TestCase):
    def test_flags_null_and_constant_series(self):
        f = pa.table(dict(transit_hour_utc=list(range(5)), station_complex_id=["A"]*5,
                          ridership=[1, 2, 2, 3, 30], transfers=[0]*5, rain_mm=[1, 0, 0, 0, 0],
                          snowfall_cm=[1, 1, 0, 0, 0], service_date=[date(2026, 1, 3)]*5,
                          local_hour=[6, 7, 8, 9, 10], arrivals=[None, 1, 2, 3, 4],
                          scheduled_matches=[None, 0, 2, 2, 2], late_arrivals=[None, 0, 1, 2, 0]))
        got = build_features(f).to_pydict()
        self.assertEqual(got["is_outlier"], [False]*4+[True])
        self.assertEqual(got["transfers_norm"], [0]*5)
        self.assertEqual(got["late_share"], [None, None, .5, 1., 0.])
        self.assertEqual(got["weather_snow_only"], [False, True, False, False, False])
        self.assertEqual(got["is_commute"], [False, True, True, True, False])
        self.assertTrue(all(got["is_weekend"]))
