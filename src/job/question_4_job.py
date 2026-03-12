from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

def create_source_kafka(t_env):
    table_name = "green_trips"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            lpep_pickup_datetime STRING,
            PULocationID INT,
            -- Aseguramos que todas las columnas que vienen en el JSON se declaren 
            -- o se ignoren los errores de parseo
            event_time AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'topic' = 'green-trips',
            'scan.startup.mode' = 'earliest-offset',
            'properties.group.id' = 'group-q4-v2',
            'format' = 'json',
            -- ESTA LÍNEA CORRIGE EL ERROR DE LOS VALORES NaN --
            'json.ignore-parse-errors' = 'true'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name

def create_sink_postgres(t_env):
    table_name = "top_pickups"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            window_start TIMESTAMP(3),
            PULocationID INT,
            num_trips BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = '{table_name}',
            'username' = 'postgres',
            'password' = 'postgres',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name

def run_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)  # Requisito para watermarks correctos con 1 partición
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    try:
        source = create_source_kafka(t_env)
        sink = create_sink_postgres(t_env)
        
        print("Enviando Job a Flink...")
        t_env.execute_sql(f"""
            INSERT INTO {sink}
            SELECT 
                TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start, 
                PULocationID, 
                COUNT(*) AS num_trips
            FROM {source}
            GROUP BY 
                TUMBLE(event_time, INTERVAL '5' MINUTE), 
                PULocationID
        """).wait()
    except Exception as e:
        print("Job failed:", str(e))

if __name__ == "__main__":
    run_job()