from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from collections import defaultdict
import json
import time

class DataStreamingPipeline:
    def __init__(self, bootstrap_servers, topic):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.consumer = KafkaConsumer(bootstrap_servers=bootstrap_servers)

    def subscribe(self, topic):
        self.consumer.subscribe([topic])

    def unsubscribe(self):
        self.consumer.unsubscribe()

    def get_partitions(self):
        return self.consumer.partitions_for_topic(self.topic)

    def get_partition_offsets(self, partition):
        return self.consumer.get_partition_offsets(self.topic, partition)

    def get_messages(self, num_messages):
        messages = []
        for msg in self.consumer:
            messages.append(msg)
            if len(messages) >= num_messages:
                break
        return messages

    def get_latest_message(self):
        partitions = self.get_partitions()
        latest_messages = {}
        for partition in partitions:
            offsets = self.get_partition_offsets(partition)
            if offsets:
                latest_offset = offsets[0]
                latest_message = self.consumer.poll(timeout_ms=1000, max_records=1, update_offsets=False)
                if latest_message:
                    latest_messages[partition] = latest_message[TopicPartition(self.topic, partition)][0]
        return latest_messages

def main():
    bootstrap_servers = ['localhost:9092']
    topic = 'test_topic'
    pipeline = DataStreamingPipeline(bootstrap_servers, topic)
    pipeline.subscribe(topic)
    while True:
        messages = pipeline.get_messages(10)
        for msg in messages:
            print(json.loads(msg.value))
        time.sleep(1)

if __name__ == '__main__':
    main()