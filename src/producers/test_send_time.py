import json
from time import time

import pandas as pd
from kafka import KafkaProducer

url = "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2025-10.parquet"

columns = [
    'lpep_pickup_datetime',
    'lpep_dropoff_datetime',
    'PULocationID',
    'DOLocationID',
    'passenger_count',
    'trip_distance',
    'tip_amount',
    'total_amount'
]

df = pd.read_parquet(url, columns=columns)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = "green-trips"

t0 = time()

for _, row in df.iterrows():

    data = row.to_dict()

    # convert datetime to string
    data['lpep_pickup_datetime'] = str(data['lpep_pickup_datetime'])
    data['lpep_dropoff_datetime'] = str(data['lpep_dropoff_datetime'])

    producer.send(topic, value=data)
    print(f"Sent: {data}")
producer.flush()

t1 = time()

print(f"took {(t1 - t0):.2f} seconds")