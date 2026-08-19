# Source code for th
# https://github.com/sakthivelooty/wiki_data_analysis


from confluent_kafka import Producer
import time
import requests
from sseclient import SSEClient
from datetime import datetime


def read_config():
  # reads the client configuration from client.properties
  # and returns it as a key-value map
  config = {}
  with open("client.properties") as fh:
    for line in fh:
      line = line.strip()
      if len(line) != 0 and line[0] != "#":
        parameter, value = line.strip().split('=', 1)
        config[parameter] = value.strip()
  return config


class WikimediaKafkaProducer:

  def __init__(self, kafka_config, topic_name, wikimedia_url, header):
    self.topic_name = topic_name
    self.wikimedia_url = wikimedia_url
    self.header = header
    self.producer = Producer(kafka_config)

  def on_message(self, event_data):
    # send data to kafka
    print(f"Sending ==> {event_data[:100]}")
    self.producer.produce(
      self.topic_name,
      key=datetime.now().isoformat(),
      value=event_data
    )
    self.producer.flush()

  def start_streaming(self):
    print("Starting WIKIMEDIA Event stream to kafka!")

    response = requests.get(
      self.wikimedia_url,
      stream=True,
      headers=self.header
    )

    client = SSEClient(response)

    try:
      for event in client.events():
        if event.event == "message":
          if event.data:
            self.on_message(event.data.replace("\\n", ""))

    except Exception as e:
      print(f"Error in Stream reading {e}")

    finally:
      self.producer.flush()




if __name__ == "__main__":

  TOPIC_NAME = "wikimedia_analysis"
  WIKIMEDIA_URL = "https://stream.wikimedia.org/v2/stream/recentchange"

  WIKIDMEDIA_HEADER = {
    'Accept': 'text/event-stream',
    'User-Agent': "wikiStreamDemo/1.0 (shantdiarbian@gmail.com)"
  }

  kafka_config = read_config()

  # print("Kafka Configuration: ", kafka_config)

  wikimedia_producer = WikimediaKafkaProducer(
    kafka_config, TOPIC_NAME, WIKIMEDIA_URL, WIKIDMEDIA_HEADER
  )

  wikimedia_producer.start_streaming()

# python3 wikimedia_kafka_producer.py