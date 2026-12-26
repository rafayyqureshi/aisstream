import math
import unittest
import app


class Records(unittest.TestCase):
    def test_archive(self):
        client = app.app.test_client()
        for route in ["/", "/history", "/live", "/api/status", "/api/evaluation"]:
            self.assertEqual(client.get(route).status_code, 200)
        rows = client.get("/api/history").get_json()
        self.assertEqual(len(rows), 100)
        for r in rows:
            self.assertTrue(r["t"].startswith("2017-07-05"))
            miss = 111195 * math.hypot(r["lat_end"]-r["pred_lat"],
                (r["lon_end"]-r["pred_lon"])*math.cos(math.radians(r["lat"])))
            self.assertAlmostEqual(miss, r["error"], delta=.003)
        self.assertEqual(client.get("/api/vessels").get_json(), [])

    def test_observed_position(self):
        r = app.CASES[0]
        msg = {"MetaData": {"MMSI": 1}, "Message": {"PositionReport": {
            "Latitude": r["lat"], "Longitude": r["lon"], "Sog": r["SOG"], "Cog": r["COG"]}}}
        self.assertEqual(app.process_position_report(msg)["latitude"], r["lat"])
        msg["Message"]["PositionReport"]["Cog"] = 360
        self.assertIsNone(app.process_position_report(msg))
