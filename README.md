# G7 Final Project

by Viru, KG, Nic and Nono

G7 solution features 3 layers of data:

* Raw: the data captured and stored as it was found and produced by the TransLink Agency
* Trusted: After data ingestion, some columns were dropped, some data was no longer needed, data was adapted to our
  standards and need. Data cleaning and transformation takes place before arriving to this stage.
* Refined: Data at this stage has been manipulated so that it is able to be consumed by BI platforms and generate
  insights and dashboards. Data have been enriched, compared and transformed further to give the most value.

G7 solution features 3 sources of data:

* TransLink Static data
* TransLink API real-time data
* Historical data: from [here](https://github.com/awcrusius/TransLink-data-analysis)
  and [here](https://www150.statcan.gc.ca/n1/pub/23-26-0003/232600032025001-eng.htm).

## Dashboards can be seen/downloaded here:

Dashboards built using the refine layer can be
found [here](https://1sfu-my.sharepoint.com/:f:/g/personal/kag18_sfu_ca/EkVaO-5PuAJIlQ1kZG48Hy8BZMtBIF9z_xx0URGjnl5uEA?e=dDCDcV).
Please feel free to explore them. They were also uploaded with the report.

## Static data:

1. Download
   from [here](https://www.translink.ca/about-us/doing-business-with-translink/app-developer-resources/gtfs/gtfs-data)
2. Unzip inside raw folder.
3. Run scripts inside etl scripts

## Real time data

Real Time data was stored
in [S3](https://s3.console.aws.amazon.com/s3/buckets/translink-realtime-polling?region=us-west-2&tab=objects) using AWS
Lambda.

Also, this object storage would hold the data of the three layers.


## Examples of how the data layers would look like when processing the data.

### Raw:

```
s3://bucket/raw/static/2025-11-07/routes.txt
s3://bucket/raw/static/2025-11-07/trips.txt
```

### Trusted:

```
s3://bucket/trusted/static/routes/2025-11-07/part-0000.parquet
s3://bucket/trusted/static/trips/2025-11-07/part-0000.parquet
```

### Refined:

```
s3://bucket/refined/static_trips_speed/2025-11-07/part*.parquet
s3://bucket/refined/static_trips_speed/2025-11-14/part*.parquet
```

## Set up

The Python dependencies are listed in requirements.txt. Install them using pip:
pip install -r requirements.txt

## Run Scripts

**Quick Start:** To run all ETL scripts at once, use Docker Compose:
```bash
docker compose up
```
This will execute all ETL scripts in a containerized Spark environment with the configured release date and base directory.

You can configure which scripts to run by editing the environment variables in `docker-compose.yml`:
- `RUN_ETL`: Set to "1" to run ETL scripts, "0" to skip
- `RUN_ANALYSIS`: Set to "1" to run analysis scripts, "0" to skip
- `RELEASE_DATE`: The GTFS data release date (e.g., "2025-11-21")

After running `docker compose up`, the data layers will be populated based on your configuration:
- **RUN_ETL** populates the **trusted** layer (cleaned and transformed GTFS data)
- **RUN_ANALYSIS** populates the **refined** layer (analysis results and insights)

### ETL Scripts (etl-scripts/)

All ETL scripts process GTFS static data from raw to trusted layer. They require two arguments:

- `<release_date>`: The date of the GTFS data release (e.g., 2025-11-28)
- `<base_directory>`: Root directory containing the data (e.g., translink-data)



#### Usage:

```bash
# Routes ETL
spark-submit etl-scripts/routes_etl.py <release_date> <base_directory>

# Trips ETL
spark-submit etl-scripts/trips_etl.py <release_date> <base_directory>

# Shapes ETL
spark-submit etl-scripts/shapes_etl.py <release_date> <base_directory>

# Stops ETL
spark-submit etl-scripts/stops_etl.py <release_date> <base_directory>

# Stop Times ETL
spark-submit etl-scripts/stop_times_etl.py <release_date> <base_directory>

# Calendar ETL
spark-submit etl-scripts/calendar_etl.py <release_date> <base_directory>

# Calendar Dates ETL
spark-submit etl-scripts/calendar_dates_etl.py <release_date> <base_directory>

# Transfers ETL
spark-submit etl-scripts/transfers_etl.py <release_date> <base_directory>
```

#### Historical Live Data ETL:

```bash
# This script uses DuckDB instead of Spark - no arguments required
python etl-scripts/historical_live_etl.py
```

### Analysis Scripts (analysis-scripts/)

#### Bus Bunching Analysis

Detects and quantifies bus bunching using GTFS static + realtime data.

```bash
spark-submit analysis-scripts/bus_bunching_analysis.py <static_root> <realtime_root> [output_dir]
# Example:
spark-submit analysis-scripts/bus_bunching_analysis.py translink-data/raw/static translink-data/raw/realtime translink-data/refined/bus_bunching
```

#### Lateness Analyzer

Analyzes arrival/departure delays per route and stop.

```bash
spark-submit analysis-scripts/lateness_analyzer.py <input_path> <output_path>
# Example:
spark-submit analysis-scripts/lateness_analyzer.py translink-data/trusted/live_history/historical_partitioned translink-data/refined/lateness
```

#### Static Trips Speed

Calculates trip duration and average speed from static GTFS data.

```bash
spark-submit analysis-scripts/static_trips_speed.py <release_date>
# Example:
spark-submit analysis-scripts/static_trips_speed.py 2025-11-28
```

#### Potential Transfer Detector

Identifies tight transfer connections between routes based on proximity and scheduled times.

```bash
spark-submit analysis-scripts/potential_transfer_detector.py <trusted_static_root> <release_date> [output_dir]
# Example:
spark-submit analysis-scripts/potential_transfer_detector.py translink-data/trusted/static 2025-11-21 translink-data/refined/potential_transfers
```

## Data Collection Scripts

These are dependencies that are used for the scripts that run the lambda functions in AWS.
Those scripts are inside `python-scripts`.

### Dependencies

pip install requests gtfs-realtime-bindings protobuf
pip install python-dotenv (secret storage)
pip install pandas (Convert API returns to dataframe)
pip install pyarrow (Allows pandas to save as parquet)

## Polling Script

### Dependencies

pip install python-dotenv
pip install pyarrow

