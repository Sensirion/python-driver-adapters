# (c) Copyright 2026 Sensirion AG, Switzerland

import bisect
import itertools
import logging
import math
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, List, Optional, Set, Tuple, Union

from sensirion_driver_adapters.i2c_adapter.i2c_channel import I2cChannel
from sensirion_driver_adapters.i2c_adapter.transceiver import ClosableI2cTransceiver
from sensirion_driver_adapters.streaming_channel import (
    Measurement,
    MeasurementBufferOverrunError,
    MeasurementStream,
)
from sensirion_driver_adapters.transfer import Transfer, execute_transfer

log = logging.getLogger(__name__)

GENERAL_CALL_ADDRESS = 0


class I2cOperation:
    """A write and/or read operation that is executed by the I2cScheduler."""

    def __init__(self, slave_address: int, tx_data: Optional[bytes], rx_length: Optional[int],
                 read_delay: float, timeout: float, on_done: Callable[["I2cOperation"], None]) -> None:
        """
        Initialize the operation.

        :param on_done: Called in the thread of the scheduler as soon as either result or error is available.
        """
        self.slave_address = slave_address
        self.tx_data = tx_data
        self.rx_length = rx_length
        self.read_delay = read_delay
        self.timeout = timeout
        self.on_done = on_done
        self.is_started = False
        self.start_time = 0.0  # time when the execution was started
        self.result: Optional[Tuple[int, Any, bytes]] = None  # status, error and data as returned by a transceiver
        self.error: Optional[Exception] = None  # exception raised by the transceiver


class I2cScheduler:
    """
    Execute all operations of an i2c bus in one thread.

    The bus is not blocked during the delay between write and read; the operations of other sensors are executed in the
    meantime. The operations of the same sensor are never mixed. The timing is best effort.

    The scheduler implements the interface of a transceiver. Hence, it can be used with an I2cConnection.
    """

    def __init__(self, transceiver: ClosableI2cTransceiver) -> None:
        self._transceiver: ClosableI2cTransceiver = transceiver
        self._sequence = itertools.count()
        # the condition protects the members below
        self._condition = threading.Condition()
        self._queue: List[Tuple[float, int, I2cOperation]] = []  # due-time, sequence-nr, op: sorted by due time
        self._waiting_for_read: Set[int] = set()  # addresses of the sensors between write and read
        self._is_closed = False
        self._thread = threading.Thread(target=self._run, name="i2c-scheduler", daemon=True)
        self._thread.start()

    @property
    def API_VERSION(self) -> int:  # noqa: the name is defined by the transceiver interface
        return self._transceiver.API_VERSION

    @property
    def STATUS_OK(self) -> int:
        return self._transceiver.STATUS_OK

    @property
    def channel_count(self):
        return self._transceiver.channel_count

    def transceive(self, slave_address, tx_data, rx_length, read_delay, timeout):
        """Execute an operation as soon as possible. Only the calling thread is blocked until it is done."""
        done = threading.Event()
        operation = I2cOperation(slave_address, tx_data, rx_length, read_delay, timeout, lambda _: done.set())
        self.submit(operation, time.monotonic())
        done.wait()
        if operation.error is not None:
            raise operation.error
        return operation.result

    def submit(self, operation: I2cOperation, due: float) -> None:
        """Schedule an operation. The due time refers to time.monotonic()."""
        with self._condition:
            if self._is_closed:
                raise RuntimeError("The i2c scheduler is closed!")
            self._enqueue(operation, due)

    def cancel(self, operation: I2cOperation) -> bool:
        """
        Remove an operation that is not yet started.

        :return: True if the operation was removed. Otherwise, on_done has been or will be called.
        """
        with self._condition:
            for i, (_, _, queued) in enumerate(self._queue):
                if queued is operation and not operation.is_started:
                    del self._queue[i]
                    return True
        return False

    def close(self) -> None:
        """Stop the scheduler and close the transceiver. Outstanding operations fail."""
        with self._condition:
            if self._is_closed:
                return
            self._is_closed = True
            self._condition.notify_all()
        self._thread.join()
        for _, _, operation in self._queue:
            operation.error = RuntimeError("The i2c scheduler was closed!")
            self._notify_done(operation)
        self._queue.clear()
        self._transceiver.close()

    def _enqueue(self, operation: I2cOperation, due: float) -> None:
        bisect.insort(self._queue, (due, next(self._sequence), operation))
        self._condition.notify_all()

    def _run(self) -> None:
        while True:
            operation = self._wait_for_operation()
            if operation is None:
                return
            try:
                is_done = self._execute(operation)
            except Exception as error:  # noqa: the error is reported to the owner of the operation
                operation.error = error
                is_done = True
            if is_done:
                self._notify_done(operation)

    def _wait_for_operation(self) -> Optional[I2cOperation]:
        """Wait until an operation can be executed and remove it from the queue. Return None if closed."""
        with self._condition:
            while not self._is_closed:
                now = time.monotonic()
                index = self._find_executable(now)
                if index is not None:
                    operation = self._queue.pop(index)[2]
                    if operation.is_started:
                        self._waiting_for_read.discard(operation.slave_address)
                    return operation
                # Operations that are due but blocked become executable after a read which is also in the queue.
                next_due = next((due for due, _, _ in self._queue if due > now), None)
                self._condition.wait(None if next_due is None else next_due - now)
        return None

    def _find_executable(self, now: float) -> Optional[int]:
        is_general_call_blocked = False
        for i, (due, _, operation) in enumerate(self._queue):
            if due > now:
                break
            if operation.is_started:
                return i
            if operation.slave_address == GENERAL_CALL_ADDRESS:  # concerns all sensors
                if not self._waiting_for_read:
                    return i
                is_general_call_blocked = True
            elif not is_general_call_blocked and self._waiting_for_read.isdisjoint(
                    (operation.slave_address, GENERAL_CALL_ADDRESS)):
                return i
        return None

    def _execute(self, operation: I2cOperation) -> bool:
        """Execute the next step of the operation; return True if the operation is completed."""
        if not operation.is_started:
            operation.is_started = True
            operation.start_time = time.time()
            if operation.tx_data is not None:
                operation.result = self._transceiver.transceive(slave_address=operation.slave_address,
                                                                tx_data=operation.tx_data, rx_length=None,
                                                                read_delay=0.0, timeout=operation.timeout)
                if operation.result[0] != self.STATUS_OK:
                    return True
            if operation.read_delay > 0:
                with self._condition:
                    self._waiting_for_read.add(operation.slave_address)
                    self._enqueue(operation, time.monotonic() + operation.read_delay)
                return False
        if operation.rx_length is not None:
            operation.result = self._transceiver.transceive(slave_address=operation.slave_address, tx_data=None,
                                                            rx_length=operation.rx_length, read_delay=0.0,
                                                            timeout=operation.timeout)
        elif operation.result is None:
            operation.result = self.STATUS_OK, None, b""
        return True

    @staticmethod
    def _notify_done(operation: I2cOperation) -> None:
        try:
            operation.on_done(operation)
        except Exception:  # noqa: the scheduler has to continue with the operations of the other sensors
            log.exception("Handling the result of an i2c operation failed")


class PollingMeasurementStream(MeasurementStream):
    """
    A measurement stream that reads the measurements periodically with an I2cScheduler.

    The timing is best effort: Reads that are late are not made up for. The timestamp of a measurement is the time when
    the read command was sent.
    """

    _stream_ids = itertools.count(1)

    def __init__(self, scheduler: I2cScheduler,
                 channel: I2cChannel,
                 read_measurement: Transfer,
                 measurement_interval_us: int,
                 open_stream: Optional[Transfer] = None,
                 close_stream: Optional[Transfer] = None,
                 first_read_us: int = 0,
                 buffered_samples: int = 100,
                 repeat_tx_data: bool = True) -> None:
        """
        Initialize the stream. For the description of the parameters see StreamingChannel.get_measurement_stream.

        If the result buffer overflows, polling stops and a persistent
        MeasurementBufferOverrunError is raised by the consumer.

        :param scheduler: The scheduler of the bus; the connection of the channel has to use it as well.
        :param channel: The channel that is used to open and close the stream. It defines the slave address and the crc.
        """
        response = read_measurement.rx_data
        if response is None:
            raise ValueError("The transfer to read the measurements needs to have a response!")
        if measurement_interval_us <= 0 or buffered_samples <= 0:
            raise ValueError("The measurement interval and the number of buffered samples need to be positive!")
        crc = channel._crc  # noqa: protected-access
        slave_address = read_measurement.slave_address
        if slave_address is None:
            slave_address = channel._slave_address  # noqa: protected-access
        self._scheduler = scheduler
        self._channel = channel
        self._response_descriptor = response
        self._slave_address = slave_address
        self._tx_data = I2cChannel.build_tx_data(read_measurement.pack(), read_measurement.command_width, crc)
        self._rx_length = response.rx_length if crc is None else response.rx_length * 3 // 2
        self._read_delay_s = read_measurement.device_busy_delay
        self._interval_s = measurement_interval_us / 1_000_000
        self._open_stream = open_stream
        self._close_stream = close_stream
        self._first_read_s = first_read_us / 1_000_000
        self._repeat_tx_data = repeat_tx_data
        self._stream_id = next(self._stream_ids)
        self._open_result: Optional[Tuple[Any, ...]] = None
        # the condition protects the members below; they are shared with the thread of the scheduler
        self._condition = threading.Condition()
        self._is_open = False
        self._is_polling = False
        self._operation: Optional[I2cOperation] = None
        self._next_read = 0.0
        self._buffer: Deque[Union[Measurement, Exception]] = deque(maxlen=buffered_samples)
        self._error: Optional[Exception] = None
        self._overrun_error: Optional[MeasurementBufferOverrunError] = None

    def open(self) -> None:
        if self._is_open:
            return
        if self._open_stream is not None:
            self._open_result = execute_transfer(self._channel, self._open_stream)
        try:
            with self._condition:
                self._is_open = True
                self._error = None
                self._overrun_error = None
                self._next_read = time.monotonic() + self._first_read_s
                self._schedule_read(send_command=True)
                self._is_polling = True
        except BaseException:  # __exit__ is not called if __enter__ fails
            self.close()
            raise

    def close(self) -> None:
        with self._condition:
            if not self._is_open:
                return
            self._is_open = False  # from now on, no further read is scheduled
            if self._operation is not None and self._scheduler.cancel(self._operation):
                self._is_polling = False
            # the sensor must not be read anymore when the stream is closed
            self._condition.wait_for(lambda: not self._is_polling)
            self._operation = None
            self._buffer.clear()
            self._condition.notify_all()
        if self._close_stream is not None:
            execute_transfer(self._channel, self._close_stream)

    def get_stream_id(self) -> int:
        return self._stream_id

    def get_open_result(self) -> Optional[Tuple[Any, ...]]:
        return self._open_result

    def due(self) -> int:
        with self._condition:
            if not self._is_open:
                raise RuntimeError("The measurement stream is not open!")
            if self._buffer or self._error is not None or self._overrun_error is not None:
                return time.monotonic_ns()
            delay = self._read_delay_s if self._operation and self._operation.tx_data is not None else 0.0
            return int((self._next_read + delay) * 1_000_000_000)

    def get_next_measurement(self) -> Optional[Measurement]:
        with self._condition:
            if not self._is_open:
                raise RuntimeError("The measurement stream is not open!")
            if self._overrun_error is not None:
                raise self._overrun_error
            if self._buffer:
                result = self._buffer.popleft()
                if isinstance(result, Exception):
                    raise result
                return result
            if self._error is not None:
                raise self._error
            return None

    def _schedule_read(self, send_command: bool) -> None:
        self._operation = I2cOperation(slave_address=self._slave_address,
                                       tx_data=self._tx_data if send_command else None,
                                       rx_length=self._rx_length,
                                       read_delay=self._read_delay_s if send_command else 0.0,
                                       timeout=0.0,
                                       on_done=self._on_read_done)
        self._scheduler.submit(self._operation, self._next_read)

    def _on_read_done(self, operation: I2cOperation) -> None:
        """Store the measurement and schedule the next read. This is called in the thread of the scheduler."""
        with self._condition:
            try:
                try:
                    result = self._create_measurement(operation)
                except Exception as error:
                    result = error
                self._add_measurement(result)
                if self._overrun_error is not None:
                    self._is_polling = False
                elif operation.error is not None:
                    self._error = operation.error
                    self._is_polling = False
                elif self._is_open:
                    self._next_read += self._interval_s
                    delay = time.monotonic() - self._next_read
                    if delay > 0:  # skip the missed reads instead of catching up with a burst
                        self._next_read += math.ceil(delay / self._interval_s) * self._interval_s
                    self._schedule_read(send_command=self._repeat_tx_data)
                else:
                    self._is_polling = False
            except Exception as error:  # noqa: the error is raised in the thread that consumes the measurements
                self._error = error
                self._is_polling = False
            self._condition.notify_all()

    def _create_measurement(self, operation: I2cOperation) -> Measurement:
        if operation.error is not None:
            raise operation.error
        status, error, rx_data = operation.result
        if status != 0:
            if isinstance(error, Exception):
                raise error
            raise IOError(f"Reading a measurement failed: {error}")
        data = self._response_descriptor.unpack(self._channel.strip_protocol(rx_data))
        return Measurement(stream_id=self._stream_id, timestamp=operation.start_time, data=data)

    def _add_measurement(self, measurement: Union[Measurement, Exception]) -> None:
        if len(self._buffer) == self._buffer.maxlen:
            timestamp = measurement.timestamp if isinstance(measurement, Measurement) else None
            self._overrun_error = MeasurementBufferOverrunError(timestamp)
            return
        self._buffer.append(measurement)
