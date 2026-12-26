# AIS Stream · Forecast error at sea

[Explore held-out records](https://rafay-qureshi.netlify.app/#work) · [Metrics](metrics.json) · [Rebuild the experiment](evaluate_ais.py)

How much will a constant-course vessel forecast miss by after one minute? A random forest estimates that distance using only information available at the forecast origin. The target is the magnitude of the position error in metres. Collision probabilities are outside this experiment.

## Held-out results

| Estimate of the miss distance | Mean absolute error | MAE averaged equally across ships |
| --- | ---: | ---: |
| Median miss on the training set | 34.80 m | 38.47 m |
| Random forest | **21.75 m** | **29.29 m** |

The underlying dead-reckoning forecast itself had a median position error of 17.18 m and a 90th percentile error of 115.03 m. The forest estimates that forecast's error without changing its coordinates.

## Data and method

[Danish Maritime Authority observations via MovingPandas](https://github.com/movingpandas/movingpandas-examples/blob/76ef15d4200ccb6c9d9971cdd3c3cfc86df05a76/2-analysis-examples/ship-data.ipynb) cover Gothenburg on 5 July 2017. The pipeline verifies the GeoPackage digest and reads 84,702 reports from 100 vessels. It removes invalid courses, speeds above 60 knots and duplicate vessel timestamps. Origins need at least 2 knots, a previous report 1–30 seconds earlier and an observed endpoint exactly 60 seconds later.

- A seeded split by MMSI separates 10,084 training cases from 49 ships and 1,794 test cases from 17 different ships. The remaining vessels had no eligible pairs.
- Features include speed, sine and cosine of course, turn rate, speed change per second and reporting interval. Geographic distances use a local approximation.
- The archive exposes 100 time-ordered cases spaced evenly by row index across the test set. Scores use all test cases. Nearby windows overlap, and busy vessels contribute more windows. This single port and day cannot establish generalization to other waters.

## Run locally

Use Python 3.12. The archive works offline with the bundled observations and requires no credentials.

```sh
python -m pip install -r requirements.txt
python -m unittest test_records
python app.py
```

Open [the archive](http://localhost:5000/). The JSON endpoints are `/api/history` and `/api/evaluation`. To regenerate both files, install `benchmark-requirements.txt` and run `python evaluate_ais.py`. The script downloads a pinned GeoPackage or verifies a local ais.gpkg file.

## Optional live mode

Set AISSTREAM_TOKEN in the server environment before starting one worker with `gunicorn -w 1 wsgi:app`. The live map at `/live` uses AISStream reports near Gothenburg. Missing credentials leave the feed disabled. Check `/api/status` for the connection state. The map uses external tiles. Routes for vessels, trajectories and proximity scores are separate from the offline experiment. Projections assume constant velocity and proximity scores are heuristic. Research only, unsuitable for navigation.
