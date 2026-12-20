"""Rebuild ``nyc_taxi.parquet`` from the public New York City taxi records.

Download both files from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page, then:

    python build_data.py yellow_tripdata_2026-09.parquet taxi_zone_lookup.csv
"""

import sys
from pathlib import Path

import duckdb

OUTPUT = Path(__file__).with_name("nyc_taxi.parquet")

QUERY = """
WITH trips AS (
    SELECT *, date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 AS ride_minutes
    FROM read_parquet($trips)
    -- 1 card, 2 cash, 0 flex fare. Disputed, free and voided trips are left out.
    WHERE payment_type IN (0, 1, 2)
      AND tpep_pickup_datetime >= '2026-09-01' AND tpep_pickup_datetime < '2026-10-01'
), plausible AS (
    -- The raw records contain meter errors, such as a 232,644 mile trip.
    SELECT * FROM trips
    WHERE ride_minutes BETWEEN 1 AND 180
      AND trip_distance BETWEEN 0.1 AND 100
      AND trip_distance / (ride_minutes / 60) <= 80
      AND fare_amount BETWEEN 3 AND 500
      AND tip_amount BETWEEN 0 AND 200
      AND total_amount BETWEEN 3 AND 700
), named AS (
    SELECT t.*, p.Borough AS from_borough, p.Zone AS from_zone, d.Borough AS to_borough, d.Zone AS to_zone
    FROM plausible t
    JOIN read_csv($zones) p ON p.LocationID = t.PULocationID
    JOIN read_csv($zones) d ON d.LocationID = t.DOLocationID
    -- Yellow cabs pick up passengers in New York City only.
    WHERE p.Borough NOT IN ('Unknown', 'N/A', 'EWR') AND d.Borough NOT IN ('Unknown', 'N/A')
), sampled AS (
    SELECT * FROM named USING SAMPLE reservoir(1000000 ROWS) REPEATABLE (2026)
)
SELECT
    from_borough AS pickup_borough,
    from_zone AS pickup_zone,
    CASE to_borough WHEN 'EWR' THEN 'New Jersey' ELSE to_borough END AS dropoff_borough,
    to_zone AS dropoff_zone,
    CASE WHEN to_zone IN ('JFK Airport', 'LaGuardia Airport', 'Newark Airport')
         THEN to_zone ELSE 'Not an airport' END AS airport,
    -- Numbered so that text order is calendar order.
    isodow(tpep_pickup_datetime) || ' ' || strftime(tpep_pickup_datetime, '%a') AS weekday,
    strftime(tpep_pickup_datetime, '%H:00') AS hour,
    strftime(tpep_pickup_datetime, 'Sep %d') AS day,
    CASE payment_type WHEN 1 THEN 'Card' WHEN 2 THEN 'Cash' ELSE 'Flex fare' END AS payment,
    round(trip_distance, 1)::FLOAT AS miles,
    round(ride_minutes, 1)::FLOAT AS minutes,
    fare_amount::FLOAT AS fare,
    tip_amount::FLOAT AS tip,
    total_amount::FLOAT AS total
FROM sampled
ORDER BY pickup_zone, day, hour, dropoff_zone
"""

if __name__ == "__main__":
    trips, zones = sys.argv[1:3]
    connection = duckdb.connect()
    connection.execute("SET threads = 1")  # keeps the sample reproducible
    table = connection.execute(QUERY, {"trips": trips, "zones": zones}).to_arrow_table()
    connection.register("result", table)
    connection.execute(
        f"COPY result TO '{OUTPUT.as_posix()}' (FORMAT parquet, COMPRESSION zstd, COMPRESSION_LEVEL 19)"
    )
    print(f"{table.num_rows:,} trips, {OUTPUT.stat().st_size / 1e6:.1f} MB")
