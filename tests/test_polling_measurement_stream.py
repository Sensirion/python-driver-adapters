# -*- coding: utf-8 -*-
import threading
import time
from contextlib import contextmanager

import pytest
from sensirion_i2c_driver import CrcCalculator

from sensirion_driver_adapters.i2c_adapter import linux_i2c_channel_provider as linux
from sensirion_driver_adapters.i2c_adapter.i2c_channel import I2cChannel
from sensirion_driver_adapters.i2c_adapter.i2c_streaming_channel import I2cStreamingChannel
from sensirion_driver_adapters.i2c_adapter.transceiver import I2cTransceiver
from sensirion_driver_adapters.rx_tx_data import RxData, TxData
from sensirion_driver_adapters.streaming_channel import MeasurementBufferOverrunError
from sensirion_driver_adapters.transfer import Transfer, execute_transfer

CRC_PARAMETERS = (8, 0x31, 0xFF, 0x00)
CRC = CrcCalculator(*CRC_PARAMETERS)
SENSOR_A = 0x44
SENSOR_B = 0x45
OTHER_RESPONSE = 0x4444


def with_crc(word: int) -> bytes:
    data = word.to_bytes(2, 'big')
    return data + bytes([CRC(data)])


class Command(Transfer):
    def pack(self):
        return self.tx_data.pack()


class Open(Command):
    tx = TxData(cmd_id=0x1111, descriptor='>H')
    rx = RxData('>H')


class Read(Command):
    tx = TxData(cmd_id=0x2222, descriptor='>H', device_busy_delay=0.001)
    rx = RxData('>H')


class SlowRead(Command):
    tx = TxData(cmd_id=0x2222, descriptor='>H', device_busy_delay=0.2)
    rx = RxData('>H')


class Close(Command):
    tx = TxData(cmd_id=0x3333, descriptor='>H')


class Other(Command):
    tx = TxData(cmd_id=0x4444, descriptor='>H', device_busy_delay=0.001)
    rx = RxData('>H')


NAMES = {b'\x11\x11': 'open', b'\x22\x22': 'read', b'\x33\x33': 'close', b'\x44\x44': 'other', b'\x06': 'reset'}


class TransceiverFake:
    """
    Replaces the LinuxI2cTransceiver.

    The response to the command 'other' is constant, all other responses contain the number of reads of the sensor.
    """
    API_VERSION = 1
    STATUS_OK = 0
    STATUS_CHANNEL_DISABLED = 1
    STATUS_NACK = 2
    STATUS_TIMEOUT = 3
    STATUS_UNSPECIFIED_ERROR = 4
    channel_count = None

    def __init__(self) -> None:
        self.calls = []  # (address, command name or '<' for a read)
        self.threads = set()
        self.nr_of_reads = {}
        self.last_command = {}
        self.awaiting_read = set()
        self.violations = []
        self.failing_reads = 0
        self.fatal_error = None
        self.is_closed = False

    def names(self, address=SENSOR_A):
        return [name for a, name in self.calls if a == address]

    def transceive(self, slave_address, tx_data, rx_length, read_delay, timeout):
        assert read_delay == 0, "the bus must not be blocked"
        assert tx_data is None or rx_length is None
        self.threads.add(threading.get_ident())
        if tx_data is not None:
            return self.write(slave_address, NAMES[tx_data])
        self.calls.append((slave_address, '<'))
        self.awaiting_read.discard(slave_address)
        self.nr_of_reads[slave_address] = self.nr_of_reads.get(slave_address, 0) + 1
        if self.last_command[slave_address] == 'other':
            return 0, None, with_crc(OTHER_RESPONSE)
        return 0, None, with_crc(self.nr_of_reads[slave_address])

    def write(self, address, name):
        self.calls.append((address, name))
        if address in self.awaiting_read or (address == 0 and self.awaiting_read):
            self.violations.append((address, name))
        if name == 'read' and self.fatal_error is not None:
            raise self.fatal_error
        if name == 'read' and self.failing_reads > 0:
            self.failing_reads -= 1
            return 2, IOError("nack"), b""
        self.last_command[address] = name
        if name in ('open', 'read', 'other'):
            self.awaiting_read.add(address)
        return 0, None, b""

    def close(self):
        self.is_closed = True


@pytest.fixture
def transceiver(monkeypatch):
    fake = TransceiverFake()
    monkeypatch.setattr(linux, 'LinuxI2cTransceiver', lambda device_file: fake)
    return fake


@pytest.fixture
def provider(transceiver):
    with linux.LinuxI2cChannelProvider("/dev/i2c-1") as provider:
        yield provider
    assert transceiver.violations == []
    assert len(transceiver.threads) <= 1


@pytest.fixture
def channel(provider) -> I2cStreamingChannel:
    result = provider.get_channel(SENSOR_A, CRC_PARAMETERS)
    assert isinstance(result, I2cStreamingChannel)
    return result


@pytest.fixture
def channel_b(provider) -> I2cStreamingChannel:
    result = provider.get_channel(SENSOR_B, CRC_PARAMETERS)
    assert isinstance(result, I2cStreamingChannel)
    return result


def create_stream(channel, read_measurement=None, **kwargs):
    arguments = dict(measurement_interval_us=2000, open_stream=Open(), close_stream=Close())
    arguments.update(kwargs)
    return channel.get_measurement_stream(read_measurement or Read(), **arguments)


@contextmanager
def opened(stream):
    stream.open()
    try:
        yield stream
    finally:
        stream.close()


def take(stream, count):
    measurements = []
    end = time.monotonic() + 5.0
    while len(measurements) < count:
        measurement = stream.get_next_measurement()
        if measurement is not None:
            measurements.append(measurement)
        else:
            assert time.monotonic() < end, "timeout"
            time.sleep(0.001)
    return measurements


def wait_until(condition, timeout=5.0):
    end = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < end, "timeout"
        time.sleep(0.001)


def test_stream_reads_measurements(channel, transceiver):
    assert isinstance(transceiver, I2cTransceiver)
    assert isinstance(channel._connection._transceiver, I2cTransceiver)
    stream = create_stream(channel)
    assert transceiver.calls == []
    with opened(stream):
        assert stream.get_open_result() == (1,)
        measurements = take(stream, 5)
    assert [m.data for m in measurements] == [(2,), (3,), (4,), (5,), (6,)]
    assert {m.stream_id for m in measurements} == {stream.get_stream_id()}
    timestamps = [m.timestamp for m in measurements]
    assert timestamps == sorted(timestamps)
    names = transceiver.names()
    assert names[:6] == ['open', '<', 'read', '<', 'read', '<']
    assert names[-1] == 'close'
    stream.close()  # closing twice has no effect
    time.sleep(0.01)
    assert transceiver.names() == names


def test_stream_can_be_reopened(channel):
    stream = create_stream(channel)
    for _ in range(2):
        with opened(stream):
            assert len(take(stream, 2)) == 2


def test_command_is_sent_once(channel, transceiver):
    with opened(create_stream(channel, repeat_tx_data=False)) as stream:
        take(stream, 3)
    assert transceiver.names()[:6] == ['open', '<', 'read', '<', '<', '<']


def test_first_read_is_delayed(channel):
    with opened(create_stream(channel, first_read_us=50_000)) as stream:
        start = time.monotonic()
        take(stream, 1)
        assert time.monotonic() - start > 0.03


def test_failing_reads_raise_and_stream_continues(channel, transceiver):
    transceiver.failing_reads = 2
    with opened(create_stream(channel)) as stream:
        for _ in range(2):
            with pytest.raises(OSError, match="nack"):
                take(stream, 1)
        assert take(stream, 1)[0].data == (2,)


def test_buffer_overrun_raises_persistent_error_and_stops_polling(channel, transceiver):
    stream = create_stream(channel, measurement_interval_us=1000, buffered_samples=3)
    with opened(stream):
        wait_until(lambda: stream._overrun_error is not None)
        reads_at_overrun = transceiver.names().count('read')
        with pytest.raises(MeasurementBufferOverrunError):
            stream.get_next_measurement()
        time.sleep(0.01)
        assert transceiver.names().count('read') == reads_at_overrun
        with pytest.raises(MeasurementBufferOverrunError):
            stream.get_next_measurement()


def test_stream_can_be_reopened_after_buffer_overrun(channel, transceiver, monkeypatch):
    stream = create_stream(channel, measurement_interval_us=1000, buffered_samples=1)
    with opened(stream):
        wait_until(lambda: stream._overrun_error is not None)
        with pytest.raises(MeasurementBufferOverrunError):
            stream.get_next_measurement()

    second_read_started = threading.Event()
    release_second_read = threading.Event()
    original_transceive = transceiver.transceive
    read_count = 0

    def gate_second_read(slave_address, tx_data, rx_length, read_delay, timeout):
        nonlocal read_count
        if tx_data == b'\x22\x22':
            read_count += 1
            if read_count == 2:
                second_read_started.set()
                if not release_second_read.wait(timeout=5):
                    raise TimeoutError("Timed out waiting to release the second read")
        return original_transceive(slave_address, tx_data, rx_length, read_delay, timeout)

    monkeypatch.setattr(transceiver, 'transceive', gate_second_read)
    with opened(stream):
        try:
            assert second_read_started.wait(timeout=5)
            measurement = stream.get_next_measurement()
            assert measurement is not None
            assert measurement.data[0] > 0
        finally:
            release_second_read.set()


def test_unexpected_error_is_raised_in_consumer(channel, channel_b, transceiver):
    transceiver.fatal_error = OSError("device is gone")
    with pytest.raises(OSError, match="device is gone"):
        with opened(create_stream(channel)) as stream:
            take(stream, 1)
    assert transceiver.names()[-1] == 'close'
    assert execute_transfer(channel_b, Other()) == (OTHER_RESPONSE,)  # the scheduler is still running


def test_polling_stream_buffer_overrun_reports_first_rejected_timestamp(channel):
    with opened(create_stream(channel, buffered_samples=3)) as stream:
        wait_until(lambda: stream._overrun_error is not None)
        assert stream._overrun_error.timestamp is not None
        with pytest.raises(MeasurementBufferOverrunError) as error:
            stream.get_next_measurement()
        assert error.value.timestamp == stream._overrun_error.timestamp


def test_due_and_nonblocking_read_lifecycle(channel):
    stream = create_stream(channel, first_read_us=60_000_000)
    with pytest.raises(RuntimeError):
        stream.due()
    assert stream.open() is None
    assert stream.due() > time.monotonic_ns()
    start = time.monotonic()
    assert stream.get_next_measurement() is None
    assert time.monotonic() - start < 0.1
    stream.close()
    with pytest.raises(RuntimeError):
        stream.due()
    with pytest.raises(RuntimeError):
        stream.get_next_measurement()


def test_close_waits_for_pending_read(channel, transceiver):
    with opened(create_stream(channel, SlowRead())):
        wait_until(lambda: 'read' in transceiver.names())
    assert transceiver.names() == ['open', '<', 'read', '<', 'close']


def test_streams_are_interleaved(channel, channel_b, transceiver):
    fast_stream = create_stream(channel_b, buffered_samples=1000)
    with opened(create_stream(channel, SlowRead())) as slow, opened(fast_stream) as fast:
        assert take(slow, 1)[0].data == (2,)
        assert [m.data for m in take(fast, 3)] == [(2,), (3,), (4,)]
    start = transceiver.calls.index((SENSOR_A, 'read'))
    end = transceiver.calls.index((SENSOR_A, '<'), start)
    assert transceiver.calls[start:end].count((SENSOR_B, '<')) >= 3


def test_command_is_not_blocked_by_other_sensor(channel, channel_b, transceiver):
    with opened(create_stream(channel, SlowRead())):
        wait_until(lambda: 'read' in transceiver.names())
        assert execute_transfer(channel_b, Other()) == (OTHER_RESPONSE,)
        assert transceiver.names() == ['open', '<', 'read']  # the read of the stream is still pending


def test_commands_to_streaming_sensor(channel, transceiver):
    with opened(create_stream(channel, measurement_interval_us=1000)) as stream:
        for _ in range(30):
            assert execute_transfer(channel, Other()) == (OTHER_RESPONSE,)
        assert (OTHER_RESPONSE,) not in [m.data for m in take(stream, 5)]


def test_general_call_waits_for_pending_read(channel, transceiver):
    with opened(create_stream(channel, SlowRead())):
        wait_until(lambda: 'read' in transceiver.names())
        channel.i2c_general_call_reset()
        assert transceiver.calls[2:5] == [(SENSOR_A, 'read'), (SENSOR_A, '<'), (0, 'reset')]


def test_provider_closes_streams(transceiver):
    with linux.LinuxI2cChannelProvider("/dev/i2c-1") as provider:
        channel = provider.get_channel(SENSOR_A, CRC_PARAMETERS)
        assert isinstance(channel, I2cStreamingChannel)
        create_stream(channel).open()
    assert transceiver.names()[-1] == 'close'
    assert transceiver.is_closed
    with pytest.raises(RuntimeError):
        execute_transfer(channel, Other())


def test_invalid_usage(channel):
    with pytest.raises(ValueError):
        channel.get_measurement_stream(Close(), measurement_interval_us=1000)
    with pytest.raises(ValueError):
        create_stream(channel, measurement_interval_us=0)
    with pytest.raises(RuntimeError):
        create_stream(channel).get_next_measurement()


def test_streaming_channel_is_an_i2c_channel(channel):
    assert isinstance(channel, I2cChannel)
