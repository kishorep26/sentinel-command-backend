"""Live updates across processes: every API process hears every event.

A WebSocket client is connected to one process, and the request that changes something is
usually handled by another. Each process therefore reads the whole topic, from "now" on,
without joining a consumer group (a group would hand each event to only one of them), and
wakes its own WebSocket push when anything arrives.
"""

import asyncio
import threading

from loguru import logger

PUSH_GAP_S = 0.2  # at most five snapshots a second per process, however many events arrive


class LiveFeed:
    def __init__(self, topic: str) -> None:
        self._topic = topic
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self, loop: asyncio.AbstractEventLoop, wake: asyncio.Event) -> None:
        self._thread = threading.Thread(
            target=self._listen, args=(loop, wake), name="live-feed", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def _listen(self, loop: asyncio.AbstractEventLoop, wake: asyncio.Event) -> None:
        from confluent_kafka import OFFSET_END, Consumer, KafkaException, TopicPartition

        from app.events import topics

        while not self._stop.is_set():
            consumer = Consumer(
                topics.client(
                    **{
                        "group.id": "sentinel-live",  # required by the client, never joined
                        "enable.auto.commit": False,
                    }
                )
            )
            try:
                known = consumer.list_topics(self._topic, timeout=10).topics[self._topic]
                if known.error is not None or not known.partitions:
                    raise KafkaException(known.error)
                consumer.assign(
                    [TopicPartition(self._topic, p, OFFSET_END) for p in known.partitions]
                )
                logger.info("Live feed listening on {n} partitions", n=len(known.partitions))
                while not self._stop.is_set():
                    message = consumer.poll(1.0)
                    if message is not None and message.error() is None:
                        loop.call_soon_threadsafe(wake.set)
            except KafkaException as exc:
                logger.warning("Live feed lost the broker, retrying: {e}", e=exc)
                self._stop.wait(5)
            except RuntimeError:
                return  # the event loop has closed: the process is shutting down
            finally:
                consumer.close()
