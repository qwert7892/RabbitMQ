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

QUEUE_REPLY = "reply_queue"
QUEUE_LOG = "log_queue"

total_requests = 0
total_errors = 0


def main():
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                                                                   credentials=pika.PlainCredentials(RABBIT_USER,
                                                                                                     RABBIT_PASS)))
    channel = connection.channel()

    channel.queue_declare(queue=QUEUE_REPLY, durable=True)
    channel.queue_declare(queue=QUEUE_LOG, durable=True)

    channel.basic_qos(prefetch_count=1)

    def process_message(ch, method, properties, body):
        global total_requests
        global total_errors


        data = json.loads(body.decode('utf-8'))
        print(data)
        request_id = data["request_id"]
        type = data.get("type")

        if type == "request":
            total_requests += 1
        if type == "error":
            total_errors += 1

        if type == "stats":
            response = {"request_id": request_id, "total_requests": total_requests, "total_errors": total_errors}
            channel.basic_publish(exchange='', routing_key=QUEUE_REPLY, body=json.dumps(response))

        channel.basic_ack(delivery_tag=method.delivery_tag)
        return None

    channel.basic_consume(queue=QUEUE_LOG, on_message_callback=process_message)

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
