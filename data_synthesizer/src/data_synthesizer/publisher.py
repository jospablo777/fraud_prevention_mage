"""Sends messages to Kafka together with the simulator's clock."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import deque
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

import orjson
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

from data_synthesizer.outbox import Message
from data_synthesizer.settings import Settings

CLOCK = b"clock"
CLOCK_SECONDS = 30.0  # that Kafka may take to send it


class Publisher(Protocol):
    async def start(self) -> dict[str, Any] | None:
        """Connect. Returns the clock as last stored, or None before the first message."""

    async def publish(self, messages: Sequence[Message], clock: dict[str, Any]) -> None:
        """Store the messages and the clock, all of them or none."""

    async def read_until(self) -> int | None:
        """The time up to which the reader group has finished all payments.

        None if that has not changed.
        """

    async def stop(self) -> None: ...


class Progress:
    """Turns the offsets that a consumer group commits into simulated time."""

    def __init__(self) -> None:
        self._unread: deque[tuple[int, dict[str, int]]] = deque()

    def sent(self, time_ms: int, ends: dict[str, int]) -> None:
        """Note where each partition ends when all payments up to a time are in."""
        if self._unread and self._unread[-1][1] == ends:
            self._unread.pop()
        self._unread.append((time_ms, ends))

    def read(self, offsets: Mapping[str, int]) -> int | None:
        """The last noted time whose payments are all finished. None if there is no new one."""
        reached = None
        while self._unread:
            time_ms, ends = self._unread[0]
            if any(offsets.get(partition, 0) < end for partition, end in ends.items()):
                break
            reached = time_ms
            self._unread.popleft()
        return reached


class KafkaPublisher:
    """Commits each batch and the clock in one transaction.

    A process that dies leaves no half batch, and the next one goes on from the stored clock.
    The transactional id also shuts out an older process that is still running.

    The clock is stored with the end of each partition of payments, so a new process can tell
    how far the reader group has come.
    """

    def __init__(self, settings: Settings) -> None:
        self._bootstrap = settings.kafka_bootstrap
        self._payments_topic = settings.payments_topic
        self._clock_topic = settings.clock_topic
        self._reader_group = settings.reader_group
        self._producer: AIOKafkaProducer | None = None
        self._admin: AIOKafkaAdminClient | None = None
        self._ends: dict[str, int] = {}  # after the last payment of each partition
        self._progress = Progress()

    async def start(self) -> dict[str, Any] | None:
        producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap,
            transactional_id="payment-simulator",
            compression_type="zstd",
            linger_ms=5,
            request_timeout_ms=15_000,
        )
        admin = AIOKafkaAdminClient(bootstrap_servers=self._bootstrap)
        try:
            await producer.start()
            await admin.start()
            clock = await self._read_clock()
        except BaseException:
            await producer.stop()
            await admin.close()
            raise
        self._producer, self._admin = producer, admin
        self._ends, self._progress = {}, Progress()
        if clock is not None:
            self._ends = clock["ends"]
            self._progress.sent(clock["time_ms"], self._ends)
        return clock

    async def publish(self, messages: Sequence[Message], clock: dict[str, Any]) -> None:
        producer = self._producer
        if producer is None:
            raise RuntimeError("The publisher is not started")
        async with producer.transaction():
            sent = [
                await producer.send(message.topic, key=message.key, value=message.value)
                for message in messages
            ]
            ends = self._ends | {
                str(stored.partition): stored.offset + 1
                for stored in await asyncio.gather(*sent)
                if stored.topic == self._payments_topic
            }
            value = orjson.dumps(clock | {"ends": ends})
            await producer.send_and_wait(self._clock_topic, key=CLOCK, value=value)
        self._ends = ends
        self._progress.sent(clock["time_ms"], ends)

    async def read_until(self) -> int | None:
        if self._admin is None:
            return None
        done = await self._admin.list_consumer_group_offsets(self._reader_group)
        return self._progress.read(
            {
                str(partition.partition): place.offset
                for partition, place in done.items()
                if partition.topic == self._payments_topic
            }
        )

    async def stop(self) -> None:
        producer, self._producer = self._producer, None
        admin, self._admin = self._admin, None
        for client in (producer and producer.stop, admin and admin.close):
            if client is not None:
                with contextlib.suppress(Exception):
                    await client()

    async def _read_clock(self) -> dict[str, Any] | None:
        """The newest record of the clock's topic, which Kafka compacts to a few records.

        An empty answer does not tell that the topic has ended. A broker that has just started
        may need longer than the timeout, and a simulator without its clock would send all
        payments again.
        """
        consumer = AIOKafkaConsumer(
            bootstrap_servers=self._bootstrap,
            isolation_level="read_committed",
            enable_auto_commit=False,
        )
        await consumer.start()
        try:
            partition = TopicPartition(self._clock_topic, 0)
            consumer.assign([partition])
            await consumer.seek_to_beginning(partition)
            [end] = (await consumer.end_offsets([partition])).values()
            newest, deadline = None, time.monotonic() + CLOCK_SECONDS
            while await consumer.position(partition) < end:
                if time.monotonic() > deadline:
                    raise TimeoutError("Kafka did not send the clock of the simulator")
                if batch := await consumer.getmany(partition, timeout_ms=1000):
                    newest = batch[partition][-1].value
            return orjson.loads(newest) if newest else None
        finally:
            await consumer.stop()
