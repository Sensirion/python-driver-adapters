# -*- coding: utf-8 -*-
import threading
import time
from contextlib import contextmanager
from unittest.mock import MagicMock

import pytest
from sensirion_i2c_driver import CrcCalculator
from sensirion_i2c_driver.errors import I2cChecksumError
from sensirion_shdlc_sensorbridge import SensorBridgePort
from sensirion_shdlc_sensorbridge.i2c_errors import SensorBridgeI2cNackError
from sensirion_shdlc_sensorbridge.types import ReadBufferResponse, RepeatedTransceiveHandle

from sensirion_driver_adapters.i2c_adapter.sensor_bridge_i2c_channel_provider import (
    SensorBridgeI2cChannelProvider, SensorBridgeMeasurementStream,
)
from sensirion_driver_adapters.rx_tx_data import RxData, TxData
from sensirion_driver_adapters.streaming_channel import Measurement, MeasurementBufferOverrunError
from sensirion_driver_adapters.transfer import Transfer

CRC = CrcCalculator(8, 0x31, 0xFF, 0x00)
SLAVE_ADDRESS = 0x44


def with_crc(*words: int) -> bytes:
    data = bytearray()
    for word in words:
        word_bytes = word.to_bytes(2, 'big')
        data += word_bytes + bytes([CRC(word_bytes)])
    return bytes(data)


class Open(Transfer):
    tx = TxData(cmd_id=0x1111, descriptor='>HH')
    rx = RxData('>H')

    def __init__(self, mode: int) -> None:
        self._mode = mode

    def pack(self):
        return self.tx_data.pack([self._mode])


class Read(Transfer):
    tx = TxData(cmd_id=0x2222, descriptor='>HH', device_busy_delay=0.005)
    rx = RxData('>HH')

    def pack(self):
        return self.tx_data.pack([7])


class Close(Transfer):
    tx = TxData(cmd_id=0x3333, descriptor='>H')

    def pack(self):
        return self.tx_data.pack()


class SensorBridgeFake:
    """Record the order of all operations that are executed on the sensor bridge."""

    def __init__(self) -> None:
        self.calls = []
        self.fail_on = None
        self.start_arguments = {}
        self.read_started = threading.Event()
        self.read_release = None
        self.read_count = 0
        self.read_error = None
        self.corrupt_crc = False
        self.lost_bytes = 0
        self.packet_status = 0
        self.next_handle = 1

    def record(self, name: str) -> None:
        self.calls.append(name)
        if name == self.fail_on:
            raise IOError(name)

    def start_repeated_i2c_transceive(self, port, interval_us, address, tx_data, rx_length, timeout_us, read_delay_us):
        self.start_arguments = dict(address=address, tx_data=tx_data, rx_length=rx_length,
                                    timeout_us=timeout_us, read_delay_us=read_delay_us)
        self.record('start')
        handle = RepeatedTransceiveHandle(self.next_handle, rx_length)
        self.next_handle += 1
        return handle

    def stop_repeated_i2c_transceive(self, _):
        self.record('stop')

    def read_buffer(self, handle, max_reads=100):
        assert max_reads == 1
        self.read_count += 1
        self.read_started.set()
        if self.read_release is not None:
            self.read_release.wait(timeout=5)
        if self.read_error is not None:
            raise self.read_error
        data = bytearray(with_crc(1, 2))
        if self.corrupt_crc:
            data[2] ^= 0xFF
        return ReadBufferResponse(handle.rx_length, self.lost_bytes, 0, bytes([self.packet_status]) + data)

    def switch_supply_off(self, _):
        self.record('supply_off')

    def execute(self, _, command):
        """Replaces I2cConnection.execute"""
        name = {b'\x11\x11': 'open', b'\x33\x33': 'close'}[bytes(command.tx_data[:2])]
        self.record(name)
        return command.interpret_response(with_crc(42)) if name == 'open' else None


@pytest.fixture
def bridge():
    return SensorBridgeFake()


@pytest.fixture
def provider(bridge):
    provider = SensorBridgeI2cChannelProvider(SensorBridgePort.ONE, serial_port='', serial_baud_rate=0)
    provider._sensor_bridge = bridge
    provider._shdlc_port = MagicMock()
    return provider


@pytest.fixture
def channel(provider, bridge):
    channel = provider.get_channel(SLAVE_ADDRESS, (8, 0x31, 0xFF, 0x00))
    channel._connection.execute = bridge.execute  # the connection is shared with the stream
    return channel


@pytest.fixture
def stream(channel):
    return channel.get_measurement_stream(Read(), measurement_interval_us=10,
                                          open_stream=Open(3), close_stream=Close(), buffered_samples=1)


@contextmanager
def opened(stream):
    stream.open()
    try:
        yield stream
    finally:
        stream.close()


def wait_for_measurement(stream):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = stream.get_next_measurement()
        if result is not None:
            return result
        time.sleep(0.001)
    pytest.fail("Timed out waiting for a measurement")


def test_stream_executes_open_and_close(stream, bridge):
    assert bridge.calls == []
    with opened(stream) as s:
        assert bridge.calls == ['open', 'start']
        assert s.get_open_result() == (42,)
        assert wait_for_measurement(s).data == (1, 2)
        assert s.get_stream_id() == 1
    assert bridge.calls == ['open', 'start', 'stop', 'close']
    stream.close()  # closing twice has no effect
    assert bridge.calls == ['open', 'start', 'stop', 'close']


def test_read_parameters_are_taken_from_transfer(stream, bridge):
    with opened(stream):
        pass
    assert bridge.start_arguments == dict(address=SLAVE_ADDRESS, tx_data=b'\x22\x22' + with_crc(7), rx_length=6,
                                          timeout_us=6000, read_delay_us=5000)


def test_open_and_close_are_optional(channel, bridge):
    with opened(channel.get_measurement_stream(Read(), measurement_interval_us=10, buffered_samples=1)) as s:
        assert s.get_open_result() is None
    assert bridge.calls == ['start', 'stop']


def test_sensor_is_closed_if_start_fails(stream, bridge):
    bridge.fail_on = 'start'
    with pytest.raises(IOError, match='start'):
        stream.open()
    assert bridge.calls == ['open', 'start', 'close']


def test_sensor_is_closed_if_stop_fails(stream, bridge):
    bridge.fail_on = 'stop'
    with pytest.raises(IOError, match='stop'):
        with opened(stream):
            pass
    assert bridge.calls[-1] == 'close'


@pytest.mark.parametrize("fail_on, expected", [(None, ValueError), ('close', IOError)])
def test_exceptions_are_not_hidden(stream, bridge, fail_on, expected):
    bridge.fail_on = fail_on
    with pytest.raises(expected):
        with opened(stream):
            raise ValueError()


def test_provider_closes_open_streams(provider, stream, bridge):
    stream.open()
    bridge.fail_on = 'close'
    port = provider._shdlc_port
    provider.release_channel_resources()
    assert bridge.calls[-3:] == ['stop', 'close', 'supply_off']
    port.close.assert_called_once()


def test_read_measurement_needs_response(channel):
    with pytest.raises(ValueError):
        channel.get_measurement_stream(Close(), measurement_interval_us=10)


def test_streaming_channel_delegates_protocol(channel):
    assert channel.strip_protocol(with_crc(5)) == b'\x00\x05'
    assert channel.timeout == 0.0


@pytest.mark.parametrize("read_error", [None, IOError("bridge read failed")])
def test_due_and_nonblocking_read_lifecycle(stream, bridge, read_error):
    with pytest.raises(RuntimeError):
        stream.due()
    bridge.read_release = threading.Event()
    bridge.read_error = read_error
    due_started = threading.Event()
    due_done = threading.Event()
    due_results = []

    def get_due():
        due_started.set()
        due_results.append(stream.due())
        due_done.set()

    due_thread = None
    try:
        assert stream.open() is None
        assert bridge.read_started.wait(timeout=5)
        due_thread = threading.Thread(target=get_due)
        due_thread.start()
        assert due_started.wait(timeout=5)
        assert not due_done.wait(timeout=0.05)
        start = time.monotonic()
        assert stream.get_next_measurement() is None
        assert time.monotonic() - start < 0.1
        bridge.read_release.set()
        assert due_done.wait(timeout=5)
        assert isinstance(due_results[0], int)
        if read_error is None:
            assert wait_for_measurement(stream).data == (1, 2)
        else:
            with pytest.raises(IOError, match="bridge read failed"):
                stream.get_next_measurement()
    finally:
        bridge.read_release.set()
        if due_thread is not None:
            due_thread.join(timeout=5)
        stream.close()
    with pytest.raises(RuntimeError):
        stream.due()
    with pytest.raises(RuntimeError):
        stream.get_next_measurement()


@pytest.mark.parametrize("ready", ["measurement", "queued_error", "worker_error", "overrun"])
def test_due_does_not_wait_for_fetch_when_result_is_ready(stream, bridge, ready):
    assert isinstance(stream, SensorBridgeMeasurementStream)
    bridge.read_release = threading.Event()
    due_done = threading.Event()
    due_results = []

    def get_due():
        due_results.append(stream.due())
        due_done.set()

    due_thread = None
    try:
        stream.open()
        assert bridge.read_started.wait(timeout=5)
        if ready == "measurement":
            stream._append_result(Measurement(1, 0.0, (1,)))
        elif ready == "queued_error":
            stream._append_result(IOError("read failed"))
        elif ready == "worker_error":
            with stream._lock:
                stream._error = IOError("worker failed")
        else:
            for index in range(3):
                stream._append_result(Measurement(1, float(index), (index,)))

        due_thread = threading.Thread(target=get_due)
        due_thread.start()
        assert due_done.wait(timeout=1)
        assert due_results[0] <= time.monotonic_ns()
        assert not bridge.read_release.is_set()
    finally:
        bridge.read_release.set()
        if due_thread is not None:
            due_thread.join(timeout=5)
        stream.close()


@pytest.mark.parametrize("interval_us, buffered_samples, poll_ns", [
    (10, 1, 1_000_000),
    (10_000, 3, 30_000_000),
    (100_000, 10, 50_000_000),
])
def test_first_fetch_waits_for_batch(channel, monkeypatch, interval_us, buffered_samples, poll_ns):
    stream = channel.get_measurement_stream(Read(), measurement_interval_us=interval_us,
                                            buffered_samples=buffered_samples)
    assert isinstance(stream, SensorBridgeMeasurementStream)
    monkeypatch.setattr(stream, '_collect_measurements', lambda: None)
    before = time.monotonic_ns()
    with opened(stream):
        after = time.monotonic_ns()
        first_fetch = stream.due()
        busy_delay_ns = 5_000_000
        assert before + busy_delay_ns + poll_ns <= first_fetch <= after + busy_delay_ns + poll_ns


def test_bridge_read_error_reaches_consumer(stream, bridge):
    bridge.read_error = IOError("bridge read failed")
    with opened(stream):
        with pytest.raises(IOError, match="bridge read failed"):
            wait_for_measurement(stream)


def test_stream_can_be_reopened(stream):
    for _ in range(2):
        with opened(stream):
            assert wait_for_measurement(stream).data == (1, 2)


def test_bridge_checksum_error_reaches_consumer(stream, bridge):
    bridge.corrupt_crc = True
    with opened(stream):
        with pytest.raises(I2cChecksumError):
            wait_for_measurement(stream)


def test_bridge_packet_error_reaches_consumer(stream, bridge):
    bridge.packet_status = 1
    with opened(stream):
        with pytest.raises(SensorBridgeI2cNackError, match="NACK"):
            wait_for_measurement(stream)


def test_bridge_lost_bytes_reach_consumer(channel, bridge):
    bridge.lost_bytes = 7
    stream = channel.get_measurement_stream(Read(), measurement_interval_us=10, buffered_samples=10)
    with opened(stream):
        with pytest.raises(OSError, match="lost 7 bytes"):
            wait_for_measurement(stream)


def test_bridge_buffer_overrun_is_persistent_and_stream_can_reopen(channel, bridge):
    bridge.read_release = threading.Event()
    stream = channel.get_measurement_stream(Read(), measurement_interval_us=100_000, buffered_samples=2)
    assert isinstance(stream, SensorBridgeMeasurementStream)
    try:
        stream.open()
        assert bridge.read_started.wait(timeout=5)
        original = [Measurement(1, float(i), (i,)) for i in range(4)]
        for result in original:
            stream._append_result(result)
        assert list(stream._buffer) == original
        stream._append_result(Measurement(1, 4.0, (4,)))
        assert list(stream._buffer) == original
        bridge.read_release.set()
        assert stream.due() <= time.monotonic_ns()
        with pytest.raises(MeasurementBufferOverrunError) as first:
            stream.get_next_measurement()
        assert first.value.timestamp == 4.0
        with pytest.raises(MeasurementBufferOverrunError) as second:
            stream.get_next_measurement()
        assert second.value is first.value

        # A failed consumer must not prevent the worker from draining the bridge.
        bridge.read_release.set()
        deadline = time.monotonic() + 5
        while bridge.read_count < 2 and time.monotonic() < deadline:
            time.sleep(0.001)
        assert bridge.read_count >= 2
        with pytest.raises(MeasurementBufferOverrunError):
            stream.get_next_measurement()
    finally:
        bridge.read_release.set()
        stream.close()

    with opened(stream):
        assert wait_for_measurement(stream).data == (1, 2)


def test_bridge_overrun_on_error_has_no_measurement_timestamp(channel, bridge):
    bridge.read_release = threading.Event()
    stream = channel.get_measurement_stream(Read(), measurement_interval_us=100_000, buffered_samples=1)
    assert isinstance(stream, SensorBridgeMeasurementStream)
    try:
        stream.open()
        assert bridge.read_started.wait(timeout=5)
        queued_error = IOError("bridge lost bytes")
        stream._append_result(queued_error)
        stream._append_result(Measurement(1, 1.0, (1,)))
        stream._append_result(IOError("another error"))
        assert stream._buffer[0] is queued_error
        with pytest.raises(MeasurementBufferOverrunError) as error:
            stream.get_next_measurement()
        assert error.value.timestamp is None
    finally:
        bridge.read_release.set()
        stream.close()


def test_due_is_now_for_buffered_measurement(channel):
    stream = channel.get_measurement_stream(Read(), measurement_interval_us=100_000, buffered_samples=10)
    assert isinstance(stream, SensorBridgeMeasurementStream)
    with opened(stream):
        deadline = time.monotonic() + 5
        while not stream._buffer and time.monotonic() < deadline:
            time.sleep(0.001)
        assert stream._buffer
        assert stream.due() <= time.monotonic_ns()
        assert stream.get_next_measurement().data == (1, 2)


def test_two_bridge_streams_can_be_consumed_independently(channel):
    first = channel.get_measurement_stream(Read(), measurement_interval_us=1000, buffered_samples=10)
    second = channel.get_measurement_stream(Read(), measurement_interval_us=1000, buffered_samples=10)
    with opened(first), opened(second):
        assert wait_for_measurement(first).stream_id == first.get_stream_id()
        assert wait_for_measurement(second).stream_id == second.get_stream_id()
        assert first.get_stream_id() != second.get_stream_id()
