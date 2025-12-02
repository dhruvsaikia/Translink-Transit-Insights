# G7 Final Project
by Viru, KG, Nic and Nono

G7 solution features 3 layers of data:
* Raw: the data captured and stored as it was found and produced by the TransLink Agency
* Trusted: After data ingestion, some columns were dropped, some data was no longer needed, data was adapted to our standards and need. Data cleaning and transformation takes place before arriving to this stage.
* Refined: Data at this stage has been manipulated so that it is able to be consumed by BI platforms and generate insights and dashboards. Data have been enriched, compared and transformed further to give the most value.

G7 solution features 3 sources of data:
* TransLink Static data
* TransLink API real-time data


## Static data:
1. Download from https://www.translink.ca/about-us/doing-business-with-translink/app-developer-resources/gtfs/gtfs-data
2. Unzip inside raw folder.
3. Run scripts inside etl scripts:

### Raw:
s3://bucket/raw/static/2025-11-10/routes.txt
s3://bucket/raw/static/2025-11-10/trips.txt

### Trusted:
s3://bucket/trusted/static/routes/2025-11-10/part-0000.parquet
s3://bucket/trusted/static/trips/2025-11-10/part-0000.parquet

### Refined:
s3://bucket/refined/user-1/Q1/metrics_for_powerBI.parquet
s3://bucket/refined/user-2/Q1/metrics_for_powerBI.parquet

## Set up
The Python dependencies are listed in requirements.txt. Install them using pip:
pip install -r requirements.txt

## Run
### etl-scripts:
These scripts require input args. For example:
shapes.etl 

G7 solution features 3 layers of data:
* Raw: the data captured and stored as it was found and produced by the TransLink Agency
* Trusted: After data ingestion, some columns were dropped, some data was no longer needed, data was adapted to our standards and need. Data cleaning and transformation takes place before arriving to this stage.
* Refined: Data at this stage has been manipulated so that it is able to be consumed by BI platforms and generate insights and dashboards. Data have been enriched, compared and transformed further to give the most value.

G7 solution features 3 sources of data:
* TransLink Static data
* TransLink API real-time data


## Static data:
1. Download from https://www.translink.ca/about-us/doing-business-with-translink/app-developer-resources/gtfs/gtfs-data
2. Unzip inside raw folder.
3. Run scripts inside etl scripts:

### Raw:
s3://bucket/raw/static/2025-11-10/routes.txt
s3://bucket/raw/static/2025-11-10/trips.txt

### Trusted:
s3://bucket/trusted/static/routes/2025-11-10/part-0000.parquet
s3://bucket/trusted/static/trips/2025-11-10/part-0000.parquet

### Refined:
s3://bucket/refined/user-1/Q1/metrics_for_powerBI.parquet
s3://bucket/refined/user-2/Q1/metrics_for_powerBI.parquet

## Set up
The Python dependencies are listed in requirements.txt. Install them using pip:
pip install -r requirements.txt

## Run
### etl-scripts:
These scripts require input args. For example:
shapes.etl 

## Data Collection Script
### Dependencies
pip install requests gtfs-realtime-bindings protobuf
pip install python-dotenv (secret storage)
pip install pandas (Convert API returns to dataframe)
pip install pyarrow (Allows pandas to save as parquet)

## Polling Script
### Dependencies
pip install python-dotenv
pip install pyarrow