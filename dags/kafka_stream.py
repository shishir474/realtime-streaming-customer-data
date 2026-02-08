from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
import json

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2021, 1, 1),
    'catchup': False
}

def get_data() -> dict:
    import requests
    # Response object
    res = requests.get('https://randomuser.me/api/')
    # parse res.text (raw json string) to python dict
    res = res.json()
    user = res['results'][0]
    return user

def format_data(user: dict) -> dict:
    # print(json.dumps(user, indent=4))
    data = {}
    data['gender'] = user['gender']
    data['first_name'] = user['name']['first']
    data['last_name'] = user['name']['last']
    location = user['location']
    data['address'] = str(location['street']['number']) + ', ' + location['street']['name'] + ', ' + location['city'] \
    + location['state'] + ', ' + location['country'] + ', ' + str(location['postcode'])

    data['email'] = user['email']
    data['username'] = user['login']['username']
    data['dob'] = user['dob']['date']
    data['registered_date'] = user['registered']['date']
    data['phone'] = user['phone']
    data['picture'] = user['picture']['medium']

    return data


def stream_data():
    from kafka import KafkaProducer
    import time
    import logging

    # creating kafka producer
    producer = KafkaProducer(bootstrap_servers=['kafka:9092'],max_block_ms = 5000)

    current_time = time.time()
    while True:
        if time.time() > current_time + 60:
            break
        try:
            user = get_data()       # produce the data
            formatted_user = format_data(user) # format it
            # publishing the data to kafka topic
            producer.send('users_created', json.dumps(formatted_user).encode('utf-8'))
        except Exception as e:
            logging.error(f"An error occured: {e}") # log the error
            # continue to loop
            continue



with DAG('user_automation',
         default_args=default_args,
         catchup=False
    ):

    streaming_task = PythonOperator(
                    task_id='stream_data_from_api',
                    python_callable=stream_data)
