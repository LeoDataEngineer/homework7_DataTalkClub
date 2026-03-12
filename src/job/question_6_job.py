from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

def create_source_kafka(t_env):
    table_name = "green_trips_tips"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            lpep_pickup_datetime STRING,
            tip_amount DOUBLE,
            event_time AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'topic' = 'green-trips',
            'scan.startup.mode' = 'earliest-offset',
            'properties.group.id' = 'group-q6-v2',
            'format' = 'json',
            -- Manejo de valores NaN en los datos
            'json.ignore-parse-errors' = 'true'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name

def create_sink_postgres(t_env):
    table_name = "hourly_tips"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            window_start TIMESTAMP(3),
            total_tip DOUBLE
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
    # Inicialización del entorno
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)
    
    try:
        source = create_source_kafka(t_env)
        sink = create_sink_postgres(t_env)

        print("Calculando propinas por hora (Tumbling Window 1h)...")
        # El ejercicio pide la hora con mayor propina total
        t_env.execute_sql(f"""
            INSERT INTO {sink}
            SELECT 
                TUMBLE_START(event_time, INTERVAL '1' HOUR) AS window_start, 
                SUM(tip_amount) AS total_tip
            FROM {source}
            GROUP BY TUMBLE(event_time, INTERVAL '1' HOUR)
        """).wait()

    except Exception as e:
        print("Error en el Job de propinas:", str(e))

if __name__ == "__main__":
    run_job()