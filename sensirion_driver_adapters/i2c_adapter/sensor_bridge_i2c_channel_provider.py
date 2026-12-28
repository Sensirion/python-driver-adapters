# (c) Copyright 2023 Sensirion AG, Switzerland

import logging
import threading
import time
from collections import deque
from functools import partial
from typing import Any, Deque, List, Optional, Tuple, Union

from sensirion_i2c_driver import I2cConnection
from sensirion_shdlc_driver import ShdlcConnection, ShdlcSerialPort
from sensirion_shdlc_sensorbridge import (
    SensorBridgeI2cProxy,
    SensorBridgePort,
    SensorBridgeShdlcDevice,
)
from sensirion_shdlc_sensorbridge.device import (
    RepeatedTransceiveHandle,
)

from sensirion_driver_adapters.channel_provider import I2cChannelProvider
from sensirion_driver_adapters.i2c_adapter.i2c_channel import I2cChannel
from sensirion_driver_adapters.i2c_adapter.i2c_streaming_channel import (
    I2cStreamingChannel,
)
from sensirion_driver_adapters.i2c_adapter.transceiver import I2cTransceiver
from sensirion_driver_adapters.streaming_channel import Measurement, MeasurementBufferOverrunError, MeasurementStream
from sensirion_driver_adapters.transfer import Transfer, execute_transfer

log = logging.getLogger(__name__)


class SensorBridgeMeasurementStream(MeasurementStream):
    def __init__(self, sensor_bridge: SensorBridgeShdlcDevice,
                 sensor_bridge_port: SensorBridgePort,
                 channel: I2cChannel,
                 read_measurement: Transfer,
                 measurement_interval_us: int,
                 open_stream: Optional[Transfer] = None,
                 close_stream: Optional[Transfer] = None,
                 first_read_us: int = 0,
                 buffered_samples: int = 100):
        response = read_measurement.rx_data
        if response is None:
            raise ValueError("The transfer to read the measurements needs to have a response!")
        if measurement_interval_us <= 0 or buffered_samples <= 0:
            raise ValueError("The measurement interval and the number of buffered samples need to be positive!")
        crc = channel._crc  # noqa: protected-access
        slave_address = read_measurement.slave_address
        if slave_address is None:
            slave_address = channel._slave_address  # noqa: protected-access

        self._open_stream = open_stream
        self._close_stream = close_stream
        self._first_read_us = first_read_us
        # the sensor bridge sends the raw bytes, hence the CRCs have to be included
        self._tx_bytes = I2cChannel.build_tx_data(read_measurement.pack(), read_measurement.command_width, crc)
        self._response_descriptor = response
        self._measurement_interval_us = measurement_interval_us
        self._buffered_samples = buffered_samples
        self._sensor_busy_delay_us = round(read_measurement.device_busy_delay * 1_000_000)
        self._channel = channel
        self._i2c_address = slave_address
        self._sensor_bridge_port = sensor_bridge_port
        self._sensor_bridge = sensor_bridge
        self._rx_length = response.rx_length if crc is None else response.rx_length * 3 // 2
        self._handle: Optional[RepeatedTransceiveHandle] = None
        self._start_time = 0.0
        self._is_open = False
        self._open_result: Optional[Tuple[Any, ...]] = None
        self._lock = threading.Lock()
        self._fetch_lock = threading.Lock()
        self._stop = threading.Event()
        self._worker: Optional[threading.Thread] = None
        self._buffer: Deque[Union[Measurement, Exception]] = deque(maxlen=2 * buffered_samples)
        self._error: Optional[Exception] = None
        self._overrun_error: Optional[MeasurementBufferOverrunError] = None
        self._next_fetch_ns = 0
        self._poll_interval_s = min(max(measurement_interval_us * buffered_samples / 1_000_000, 0.001), 0.05)

    def open(self) -> None:
        if self._is_open:
            return
        if self._open_stream is not None:
            self._open_result = execute_transfer(self._channel, self._open_stream)
        self._is_open = True
        try:
            time.sleep(self._first_read_us / 1_000_000)
            self._handle = self._sensor_bridge.start_repeated_i2c_transceive(
                self._sensor_bridge_port,
                self._measurement_interval_us,
                self._i2c_address,
                self._tx_bytes,
                self._rx_length,
                timeout_us=self._sensor_busy_delay_us + 1000,  # the timeout must be larger than the read delay
                read_delay_us=self._sensor_busy_delay_us)
            with self._lock:
                self._start_time = time.time()
                self._buffer.clear()
                self._error = None
                self._overrun_error = None
                self._next_fetch_ns = (time.monotonic_ns() + self._sensor_busy_delay_us * 1000
                                       + int(self._poll_interval_s * 1_000_000_000))
                self._stop.clear()
            self._worker = threading.Thread(target=self._collect_measurements, name="sensor-bridge-stream", daemon=True)
            self._worker.start()
        except BaseException:  # __exit__ is not called if __enter__ fails
            self.close()
            raise

    def close(self) -> None:
        if not self._is_open:
            return
        self._is_open = False
        self._stop.set()
        worker, self._worker = self._worker, None
        if worker is not None and worker.is_alive():
            worker.join()
        handle, self._handle = self._handle, None
        with self._lock:
            self._buffer.clear()
        try:
            if handle is not None:
                self._sensor_bridge.stop_repeated_i2c_transceive(handle)
        finally:
            if self._close_stream is not None:
                execute_transfer(self._channel, self._close_stream)

    def get_open_result(self) -> Optional[Tuple[Any, ...]]:
        return self._open_result

    def get_stream_id(self) -> int:
        if not self._is_open or self._handle is None:
            raise RuntimeError("The measurement stream is not open!")
        return self._handle.raw_handle

    def due(self) -> int:
        with self._lock:
            if not self._is_open:
                raise RuntimeError("The measurement stream is not open!")
            if self._buffer or self._error is not None or self._overrun_error is not None:
                return time.monotonic_ns()
        # Do not hold _lock while waiting: get_next_measurement() must remain non-blocking.
        with self._fetch_lock, self._lock:
            if self._buffer or self._error is not None or self._overrun_error is not None:
                return time.monotonic_ns()
            return self._next_fetch_ns

    def get_next_measurement(self) -> Optional[Measurement]:
        with self._lock:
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

    def _collect_measurements(self) -> None:
        delay = max(0.0, (self._next_fetch_ns - time.monotonic_ns()) / 1_000_000_000)
        while not self._stop.wait(delay):
            with self._fetch_lock:
                try:
                    response = self._sensor_bridge.read_buffer(self._handle, max_reads=1)
                    received = time.time()
                    if response.lost_bytes:
                        self._append_result(IOError(f"Sensor bridge lost {response.lost_bytes} bytes of measurements"))
                    count = len(response.values)
                    interval = min(self._measurement_interval_us / 1_000_000,
                                   max(0.0, (received - self._start_time) / count)) if count else 0.0
                    for index, value in enumerate(response.values):
                        try:
                            if value.error:
                                raise value.error
                            data = self._response_descriptor.unpack(self._channel.strip_protocol(value.data))
                            result = Measurement(self._handle.raw_handle, self._start_time + index * interval, data)
                        except Exception as error:
                            result = error
                        self._append_result(result)
                    self._start_time = min(self._start_time + count * interval, received) if count else received
                    delay = 0.0 if response.remaining_bytes else self._poll_interval_s
                    with self._lock:
                        self._next_fetch_ns = time.monotonic_ns() + int(delay * 1_000_000_000)
                except Exception as error:
                    with self._lock:
                        self._error = error
                    return

    def _append_result(self, result: Union[Measurement, Exception]) -> None:
        with self._lock:
            if self._overrun_error is not None:
                return
            if len(self._buffer) == self._buffer.maxlen:
                timestamp = result.timestamp if isinstance(result, Measurement) else None
                self._overrun_error = MeasurementBufferOverrunError(timestamp)
                return
            self._buffer.append(result)


class SensorBridgeI2cChannelProvider(I2cChannelProvider):
    """Create a channel that is using a I2cConnection to communicate with a sensor over the SensorBridgeShdlcDevice."""

    def __init__(self, sensor_bridge_port: SensorBridgePort,
                 serial_port: str,
                 serial_baud_rate: int,
                 *args, **kwargs):
        """
        Initialize additional members for sensor bridge channel.

        :param sensor_bridge_port:
            The port of the sensor bridge where the sensor is attached
        :param serial_port:
            The serial port or serial device that is used by a programming device that uses the serial interface
        :param serial_baud_rate:
            The baud rate that can be applied on the serial line used by a programming device that uses the serial
            interface.
        """
        super().__init__(*args, **kwargs)
        self._sensor_bridge_port: SensorBridgePort = sensor_bridge_port
        self.serial_port = serial_port
        self.serial_baud_rate = serial_baud_rate
        self._shdlc_port: Optional[ShdlcSerialPort] = None
        self._sensor_bridge: Optional[SensorBridgeShdlcDevice] = None
        self._i2c_transceiver: Optional[I2cTransceiver] = None
        self._streams: List[SensorBridgeMeasurementStream] = []

    def release_channel_resources(self):
        """
        Free up all resources that where acquired when initializing the channel:
            - switch off power
            - release serial connection
        """
        if self._sensor_bridge is None:
            return
        for stream in self._streams:
            try:
                stream.close()
            except Exception:  # noqa: a failing sensor must not prevent the release of the remaining resources
                log.exception("Closing the measurement stream failed")
        self._streams.clear()
        assert self._sensor_bridge_port is not None, "Illegal state: SensorBridgePort is None!"
        assert self._shdlc_port is not None, "Illegal state: Shdlc port is None!"
        self._sensor_bridge.switch_supply_off(self._sensor_bridge_port)
        self._shdlc_port.close()
        self._shdlc_port = None

    def prepare_channel(self):
        """Initialize a concrete channel object that can be used to create a new sensor instance."""
        self._shdlc_port = ShdlcSerialPort(port=self.serial_port, baudrate=self.serial_baud_rate)
        self._sensor_bridge = SensorBridgeShdlcDevice(connection=ShdlcConnection(self._shdlc_port),
                                                      slave_address=0)
        self._sensor_bridge.set_i2c_frequency(self._sensor_bridge_port, frequency=self.i2c_frequency)
        self._sensor_bridge.set_supply_voltage(self._sensor_bridge_port, voltage=self.supply_voltage)
        self._sensor_bridge.switch_supply_on(self._sensor_bridge_port)
        self._i2c_transceiver = SensorBridgeI2cProxy(self._sensor_bridge, port=self._sensor_bridge_port)
        time.sleep(0.1)

    def get_channel(self, slave_address: int,
                    crc_parameters: Optional[Tuple[int, int, int, int]]) -> I2cStreamingChannel:
        """
        Create and return an initialized channel based on an I2cConnection.

        The channel provider can return several channels with different channel parameters. This is needed in case
        more than one sensor is attached on the same bus.

        :param slave_address:
            The i2c address where the sensor is attached
        :param crc_parameters:
            The crc calculator that can compute the crc checksum of the byte stream
        """

        i2c_channel = I2cChannel(I2cConnection(self._i2c_transceiver),
                                 slave_address=slave_address,
                                 crc=self.try_create_crc_calculator(crc_parameters))
        channel = I2cStreamingChannel(
            partial(self._create_measurement_stream, i2c_channel),
            i2c_channel=i2c_channel)
        return channel

    def _create_measurement_stream(self, i2c_channel: I2cChannel,
                                   read_measurement: Transfer,
                                   measurement_interval_us: int,
                                   open_stream: Optional[Transfer] = None,
                                   close_stream: Optional[Transfer] = None,
                                   first_read_us: int = 0,
                                   buffered_samples: int = 100,
                                   repeat_tx_data: bool = True  # noqa: the sensor bridge always repeats the tx data
                                   ) -> MeasurementStream:
        stream = SensorBridgeMeasurementStream(self._sensor_bridge,
                                               self._sensor_bridge_port,
                                               i2c_channel,
                                               read_measurement,
                                               measurement_interval_us,
                                               open_stream=open_stream,
                                               close_stream=close_stream,
                                               first_read_us=first_read_us,
                                               buffered_samples=buffered_samples)
        self._streams.append(stream)
        return stream
