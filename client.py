import json
import pika
import time
from uuid import uuid4

RABBIT_HOST = 'localhost'
RABBIT_PORT = 5672
RABBIT_USER = 'admin'
RABBIT_PASS = 'admin123'

QUEUE_COMPUTE = "compute_queue"
QUEUE_REPLY = "reply_queue"
QUEUE_LOG = "log_queue"

connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=RABBIT_PORT,
                                                               credentials=pika.PlainCredentials(RABBIT_USER,
                                                                                                 RABBIT_PASS)))
channel = connection.channel()

channel.queue_declare(queue='compute_queue', durable=True)
channel.queue_declare(queue='reply_queue', durable=True)
channel.queue_declare(queue='log_queue', durable=True)


# channel.basic_publish(exchange='', routing_key='compute_queue',
#                      body=json.dumps({"request_id": 1, "request": "solve", "params": '1 2 3 4 5 6'}))
# channel.basic_publish(exchange='', routing_key='compute_queue', body=json.dumps({"request_id": 2, "request": "stats"}))


def wait_for_reply(channel, request_id, timeout=10):
    start_time = time.time()

    while time.time() - start_time < timeout:
        method, properties, body = channel.basic_get(
            queue='reply_queue',
        )

        if method is None:
            time.sleep(0.2)
            continue

        message = json.loads(body.decode('utf-8'))

        if message.get('request_id') == request_id:
            print("[x] Received:", message)
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return message

        channel.basic_ack(delivery_tag=method.delivery_tag)
        time.sleep(0.2)

    print("Ответ не получен за отведённое время")
    return None


while True:
    req = input("> ")

    if req == "exit":
        break

    request_id = uuid4().int
    if req == "stats":
        request = {"request_id": request_id, "type": "stats"}
        channel.basic_publish(exchange='', routing_key=QUEUE_LOG, body=json.dumps(request),
                              properties=pika.BasicProperties(delivery_mode=2))
        wait_for_reply(channel, request_id)
        continue
    try:
        params = list(map(float, req.split()))
        request = {"request_id": request_id, "params": params}
        channel.basic_publish(exchange='', routing_key=QUEUE_COMPUTE, body=json.dumps(request))
        wait_for_reply(channel, request_id)
    except Exception as e:
        print(e)