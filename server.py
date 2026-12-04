import pika
import sys
import os
import json
import time
from utils import *

RABBIT_HOST = 'localhost'
RABBIT_PORT = 5672
RABBIT_USER = 'admin'
RABBIT_PASS = 'admin123'

QUEUE_COMPUTE = "compute_queue"
QUEUE_REPLY = "reply_queue"
QUEUE_LOG = "log_queue"


def main():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                                                                   credentials=pika.PlainCredentials(RABBIT_USER,
                                                                                                     RABBIT_PASS)))
    channel = connection.channel()

    channel.queue_declare(queue=QUEUE_COMPUTE, durable=True)
    channel.queue_declare(queue=QUEUE_REPLY, durable=True)
    channel.queue_declare(queue=QUEUE_LOG, durable=True)

    channel.basic_qos(prefetch_count=1)

    def process_message(ch, method, properties, body):

        data = json.loads(body.decode('utf-8'))
        print(data)
        request_id = data.get("request_id")
        params = data.get("params")

        try:
            result = kramer_method(*params)
            response = {
                'request_id': request_id,
                'status': 'ok',
                'result': [result[0], result[1]]
            }
            log = {"request_id": request_id, "type": "request"}
            channel.basic_ack(delivery_tag=method.delivery_tag)
        except DeterminatorIsNull as e:
            response = {
                'request_id': request_id,
                'status': 'error',
                'error': str(e)
            }
            log = {"request_id": request_id, "type": "error"}
            channel.basic_ack(delivery_tag=method.delivery_tag)
        channel.basic_publish(exchange='', routing_key=QUEUE_LOG, body=json.dumps(log), properties=pika.BasicProperties(delivery_mode=2))
        channel.basic_publish(exchange='', routing_key=QUEUE_REPLY, body=json.dumps(response))
        return None

    channel.basic_consume(queue=QUEUE_COMPUTE, on_message_callback=process_message)

    print(' [*] Waiting for messages. To exit press CTRL+C')
    channel.start_consuming()


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('Interrupted')
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
