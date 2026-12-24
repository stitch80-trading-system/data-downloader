"""In-memory stand-ins for the confluent-kafka Producer and AdminClient."""

from concurrent.futures import Future
from types import SimpleNamespace

from confluent_kafka import KafkaError, KafkaException


def _done(result=None, error=None) -> Future:
    future = Future()
    if error is not None:
        future.set_exception(error)
    else:
        future.set_result(result)
    return future


class FakeBroker:
    """Topics as {name: [partition, ...]}, each partition a [earliest, latest] offset pair."""

    def __init__(self):
        self.topics = {}
        self.events = []


class FakeProducer:
    """Delivers queued messages, and fires their callbacks, on flush().

    `fail_at` holds indexes of produced messages whose delivery fails;
    `stuck_at` holds indexes that stay queued, as if the flush timed out.
    """

    def __init__(self, broker, fail_at=(), stuck_at=()):
        self.broker = broker
        self.fail_at = set(fail_at)
        self.stuck_at = set(stuck_at)
        self.messages = []
        self._queue = []

    def produce(self, topic, key, value, headers, callback):
        index = len(self.messages)
        self.messages.append(SimpleNamespace(topic=topic, key=key, value=value, headers=headers))
        self.broker.events.append(("produce", topic))
        self._queue.append((index, topic, callback))

    def flush(self, timeout=None):
        queue, self._queue = self._queue, []
        for index, topic, callback in queue:
            if index in self.stuck_at:
                self._queue.append((index, topic, callback))
            elif index in self.fail_at:
                callback(KafkaError(KafkaError._MSG_TIMED_OUT), None)
            else:
                self.broker.topics[topic][0][1] += 1
                callback(None, None)
        return len(self._queue)


class FakeAdminClient:
    def __init__(self, broker, delete_error=None):
        self.broker = broker
        self.delete_error = delete_error

    def list_topics(self, topic=None, timeout=None):
        names = [topic] if topic else list(self.broker.topics)
        return SimpleNamespace(topics={
            name: SimpleNamespace(
                error=None,
                partitions={i: None for i in range(len(self.broker.topics[name]))},
            )
            for name in names
        })

    def create_topics(self, new_topics):
        for new_topic in new_topics:
            self.broker.topics[new_topic.topic] = [[0, 0]]
        return {new_topic.topic: _done() for new_topic in new_topics}

    def list_offsets(self, requests):
        result = {}
        for tp, spec in requests.items():
            earliest, latest = self.broker.topics[tp.topic][tp.partition]
            # OffsetSpec.earliest() and OffsetSpec.latest() differ only by class.
            offset = earliest if "Earliest" in type(spec).__name__ else latest
            result[tp] = _done(SimpleNamespace(offset=offset))
        return result

    def delete_records(self, topic_partitions):
        result = {}
        for tp in topic_partitions:
            if self.delete_error is not None:
                result[tp] = _done(error=KafkaException(self.delete_error))
                continue
            self.broker.topics[tp.topic][tp.partition][0] = tp.offset
            self.broker.events.append(("delete", tp.topic, tp.partition, tp.offset))
            result[tp] = _done(SimpleNamespace(low_watermark=tp.offset))
        return result
