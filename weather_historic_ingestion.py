import openmeteo_requests

import pandas as pd
import requests_cache
from retry_requests import retry

from io import BytesIO

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

# --- Step 1: Retreive the data from the API 

cities = {
    "Stockholm": (59.3293, 18.0686),
    "Gothenburg": (57.7089, 11.9746),
    "Malmo": (55.6050, 13.0038)
}


# Cache + retry
cache_session = requests_cache.CachedSession(
    ".cache",
    expire_after=3600
)

retry_session = retry(
    cache_session,
    retries=5,
    backoff_factor=0.2
)


# Setup API client
openmeteo = openmeteo_requests.Client(session=retry_session)


# Historical period
start_date = "2016-09-21"
end_date = "2026-09-21"


# API request
url = "https://archive-api.open-meteo.com/v1/archive"

params = {
    "latitude": cities['Stockholm'][0],
    "longitude": cities['Stockholm'][1],
    "start_date": start_date,
    "end_date": end_date,
    "hourly": [
       "temperature_2m",
       "relative_humidity_2m",
       "precipitation", 
       "rain",
       "snowfall",
       "snow_depth",
       "weather_code",
       "surface_pressure",
       "pressure_msl",
       "cloud_cover_low",
       "cloud_cover",
       "cloud_cover_mid",
       "cloud_cover_high",
       "wind_speed_10m",
       "wind_speed_100m",
       "wind_direction_100m",
       "wind_direction_10m",
       "wind_gusts_10m",
       "soil_temperature_0_to_7cm",
       "soil_temperature_7_to_28cm",
       "soil_moisture_0_to_7cm",
       "soil_moisture_7_to_28cm"
    ],
}

responses = openmeteo.weather_api(url, params=params)

# First location (stockholm)
response = responses[0]

print(f"Coordinates: {response.Latitude()}°N {response.Longitude()}°E")
print(f"Elevation: {response.Elevation()} m asl")
print(f"Timezone difference to GMT+0: {response.UtcOffsetSeconds()}s")


# Extract hourly data
hourly = response.Hourly()

hourly_data = {
    "timestamp": pd.date_range(
        start=pd.to_datetime(hourly.Time(), unit="s", utc=True),
        end=pd.to_datetime(hourly.TimeEnd(), unit="s", utc=True),
        freq=pd.Timedelta(seconds=hourly.Interval()),
        inclusive="left"
    )
}

# Match the order of variables in the API request
weather_variables = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation", 
    "rain",
    "snowfall",
    "snow_depth",
    "weather_code",
    "surface_pressure",
    "pressure_msl",
    "cloud_cover_low",
    "cloud_cover",
    "cloud_cover_mid",
    "cloud_cover_high",
    "wind_speed_10m",
    "wind_speed_100m",
    "wind_direction_100m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "soil_temperature_0_to_7cm",
    "soil_temperature_7_to_28cm",
    "soil_moisture_0_to_7cm",
    "soil_moisture_7_to_28cm"
]

for i, variable in enumerate(weather_variables):
    hourly_data[variable] = hourly.Variables(i).ValuesAsNumpy()


# Create DataFrame
weather_df = pd.DataFrame(hourly_data)

print(f"Rows: {len(weather_df)}")
print(f"Columns: {len(weather_df.columns)}")



# --- Step 2: convert it to a parquet

buffer = BytesIO()

weather_df.to_parquet(
    buffer,
    index=False,
    engine="pyarrow"
)

buffer.seek(0)


# --- Step 3: Upload it to the ADLS

storage_account_name = "group1sa"

account_url = f"https://{storage_account_name}.blob.core.windows.net"

credential = DefaultAzureCredential()

blob_service_client = BlobServiceClient(
    account_url=account_url,
    credential=credential
)

container_client = blob_service_client.get_container_client("landing")

blob_client = container_client.get_blob_client(
    "weather/historical/stockholm/weather.parquet"
)

blob_client.upload_blob(
    buffer,
    overwrite=True
)

print("Historical weather data uploaded successfully.")
