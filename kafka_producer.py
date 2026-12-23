import json
import time
from kafka import KafkaProducer
from poll_response_api import PollResponseAPI


def run_producer():
  producer = KafkaProducer(
      bootstrap_servers=['localhost:9092'],
      value_serializer=lambda v: json.dumps(v).encode('utf-8'),
  )

  poll_api = PollResponseAPI()
  topic_name = 'poll-topic'

  print(f"[*] Producing simulated poll responses to topic '{topic_name}'...")

  try:
    while True:
      raw_response = poll_api.poll_response_api()
      response_data = json.loads(raw_response)

      producer.send(topic_name, value=response_data)
      producer.flush()

      print(f"[+] Sent Response ID: {response_data['answer_id']}")
      time.sleep(2)

  except KeyboardInterrupt:
    print('\n[!] Producer stopped manually.')
  finally:
    producer.close()


if __name__ == '__main__':
  run_producer()