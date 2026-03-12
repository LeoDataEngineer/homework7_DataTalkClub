import psycopg2
import json
from kafka import KafkaConsumer
from datetime import datetime

# --- CONFIGURACIÓN ---
server = 'localhost:9092'
topic_name = 'green-trips'

# Deserializador flexible: intenta convertir el JSON a un objeto simple (Namespace)
# o simplemente devuélvelo como diccionario para evitar errores de la clase Ride
def custom_deserializer(v):
    return json.loads(v.decode('utf-8'))

# Conexión a Kafka
consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=[server],
    auto_offset_reset='earliest',
    group_id='homework-final-check',
    value_deserializer=custom_deserializer,
    consumer_timeout_ms=10000 
)

# Conexión a Postgres
conn = psycopg2.connect(
    host='localhost',
    port=5432,
    database='postgres',
    user='postgres',
    password='postgres'
)
conn.autocommit = True
cur = conn.cursor()

# --- PREPARACIÓN DE LA TABLA ---
print("Preparando tabla en PostgreSQL...")
cur.execute("""
    DROP TABLE IF EXISTS processed_events_homework2;
    CREATE TABLE processed_events_homework2 (
        PULocationID INT,
        DOLocationID INT,
        trip_distance FLOAT,
        total_amount FLOAT,
        pickup_datetime TIMESTAMP
    );
""")

# --- PROCESAMIENTO ---
print(f"Escuchando {topic_name}...")

trips_over_5_count = 0
total_processed = 0

try:
    for message in consumer:
        ride = message.value  # Ahora es un diccionario dict
        
        # 1. Extraer distancia y contar (Pregunta 3)
        # Usamos .get() para evitar errores si la columna no existe
        distance = float(ride.get('trip_distance', 0))
        if distance > 5.0:
            trips_over_5_count += 1
        
        # 2. Extraer fecha (manejando lpep o tpep)
        pickup_raw = ride.get('lpep_pickup_datetime') or ride.get('tpep_pickup_datetime')
        
        try:
            # Si viene como milisegundos (int/float)
            if isinstance(pickup_raw, (int, float)):
                pickup_dt = datetime.fromtimestamp(pickup_raw / 1000.0)
            else:
                # Si viene como string
                pickup_dt = pickup_raw
        except:
            pickup_dt = datetime.now() # Fallback

        # 3. Insertar en Postgres
        cur.execute(
            """INSERT INTO processed_events_homework2 
               (PULocationID, DOLocationID, trip_distance, total_amount, pickup_datetime) 
               VALUES (%s, %s, %s, %s, %s)""",
            (
                ride.get('PULocationID'), 
                ride.get('DOLocationID'), 
                distance, 
                float(ride.get('total_amount', 0)), 
                pickup_dt
            )
        )
        
        total_processed += 1
        if total_processed % 1000 == 0:
            print(f"Procesados {total_processed} registros...")

except Exception as e:
    print(f"Se detuvo el proceso: {e}")

finally:
    print("\n" + "="*40)
    print(f"  RESULTADO FINAL - PREGUNTA 3")
    print(f"  Viajes con distancia > 5.0: {trips_over_5_count}")
    print("="*40)
    print(f"Total registros en Postgres: {total_processed}")
    
    cur.close()
    conn.close()
    consumer.close()