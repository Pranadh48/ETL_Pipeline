from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.decorators import task

from datetime import timedelta
import pendulum
import logging

# Logger
logger = logging.getLogger(__name__)

# API Configuration
LATITUDE = '51.5074'
LONGITUDE = '-0.1278'

POSTGRES_CONN_ID = 'postgres_default'
API_CONN_ID = 'open_meteo_api'

# Default Arguments
default_args = {
    'owner': 'airflow',
    'start_date': pendulum.datetime(2026, 11, 20, tz="UTC"),
    'retries': 3,
    'retry_delay': timedelta(minutes=5)
}


# Failure Notification Callback
def task_failure_alert(context):
    task_id = context['task_instance'].task_id
    dag_id = context['task_instance'].dag_id
    error = context.get('exception')

    logger.error(
        f"Task Failed | DAG: {dag_id} | Task: {task_id} | Error: {error}"
    )


# DAG Definition
with DAG(
    dag_id='weather_etl_pipeline',
    default_args=default_args,
    schedule='@daily',
    catchup=False,
    on_failure_callback=task_failure_alert,
    tags=['ETL', 'Weather', 'Data Engineering']
) as dag:

    # EXTRACT
    @task()
    def extract_weather_data():

        try:
            http_hook = HttpHook(
                http_conn_id=API_CONN_ID,
                method='GET'
            )

            endpoint = (
                f'/v1/forecast?latitude={LATITUDE}'
                f'&longitude={LONGITUDE}'
                '&current=temperature_2m,wind_speed_10m,'
                'wind_direction_10m,weather_code'
            )

            response = http_hook.run(endpoint)
            response.raise_for_status()

            weather_data = response.json()

            logger.info("Weather data extracted successfully")

            return weather_data

        except Exception:
            logger.exception("Weather data extraction failed")
            raise

    # TRANSFORM
    @task()
    def transform_weather_data(weather_data):

        try:
            current_weather = weather_data['current']

            transformed_data = {
                'latitude': LATITUDE,
                'longitude': LONGITUDE,
                'temperature': current_weather['temperature_2m'],
                'windspeed': current_weather['wind_speed_10m'],
                'winddirection': current_weather['wind_direction_10m'],
                'weathercode': current_weather['weather_code']
            }

            logger.info("Weather data transformed successfully")

            return transformed_data

        except (KeyError, TypeError) :
            logger.exception("Weather data transformation failed")
            raise

    # DATA QUALITY VALIDATION
    @task()
    def validate_weather_data(data):

        required_fields = [
            'latitude',
            'longitude',
            'temperature',
            'windspeed',
            'winddirection',
            'weathercode'
        ]

        try:
            for field in required_fields:

                if field not in data or data[field] is None:
                    raise ValueError(f"Missing or invalid field: {field}")

            if not isinstance(data['temperature'], (int, float)):
                raise ValueError("Invalid temperature value")

            if not isinstance(data['windspeed'], (int, float)):
                raise ValueError("Invalid windspeed value")

            if not isinstance(data['weathercode'], int):
                raise ValueError("Invalid weather code")

            logger.info("Data quality validation passed")

            return data

        except Exception:
            logger.exception("Data quality validation failed")
            raise

    # LOAD
    @task()
    def load_weather_data(data):

        pg_hook = PostgresHook(
            postgres_conn_id=POSTGRES_CONN_ID
        )

        conn = None

        try:
            conn = pg_hook.get_conn()

            with conn.cursor() as cursor:

                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS weather_data (
                        id SERIAL PRIMARY KEY,
                        latitude VARCHAR(50),
                        longitude VARCHAR(50),
                        temperature FLOAT,
                        windspeed FLOAT,
                        winddirection FLOAT,
                        weathercode INT,
                        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(latitude, longitude, timestamp)
                    )
                """)

                cursor.execute("""
                    INSERT INTO weather_data (
                        latitude,
                        longitude,
                        temperature,
                        windspeed,
                        winddirection,
                        weathercode
                    )
                    SELECT %s, %s, %s, %s, %s, %s
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM weather_data
                        WHERE latitude = %s
                        AND longitude = %s
                        AND timestamp::date = CURRENT_DATE
                    )
                """, (
                    data['latitude'],
                    data['longitude'],
                    data['temperature'],
                    data['windspeed'],
                    data['winddirection'],
                    data['weathercode'],
                    data['latitude'],
                    data['longitude']
                ))

            conn.commit()

            logger.info("Weather data loaded successfully")

        except Exception:
            if conn:
                conn.rollback()

            logger.exception("Weather data loading failed")
            raise

        finally:
            if conn:
                conn.close()

    # DAG WORKFLOW
    weather_data = extract_weather_data()

    transformed_data = transform_weather_data(weather_data)

    validated_data = validate_weather_data(transformed_data)

    load_weather_data(validated_data)
