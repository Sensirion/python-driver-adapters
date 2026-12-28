# (c) Copyright 2026 Sensirion AG, Switzerland

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Deque, Optional, Protocol, Tuple, Union

from sensirion_driver_adapters.transfer import Transfer


@dataclass
class MeasurementPacket:
    timestamp: float
    data: Optional[bytes]


@dataclass
class Measurement:
    stream_id: int  # the id of the stream that produced this measurement
    timestamp: float  # the timestamp of the measurement
    data: Tuple[Any, ...]  # the measurement data


class MeasurementBufferOverrunError(RuntimeError):
    """The local measurement buffer overflowed and the stream must be reopened.

    ``timestamp`` is the estimated timestamp of the first rejected measurement,
    or None if the rejected result was an error rather than a measurement.
    """

    def __init__(self, timestamp: Optional[float] = None) -> None:
        self.timestamp = timestamp
        super().__init__("The local measurement buffer overflowed; close and reopen the stream")


def _append_buffered_result(buffer: Deque[Union[Measurement, Exception]],
                            result: Union[Measurement, Exception]) -> bool:
    """Append a result, preserving queued errors when the bounded buffer overflows.

    Return True when a result was dropped. If the buffer contains only errors,
    retain them until the consumer has had an opportunity to observe them.
    """
    if len(buffer) == buffer.maxlen:
        for index, item in enumerate(buffer):
            if not isinstance(item, Exception):
                del buffer[index]
                break
        else:
            return True
        buffer.append(result)
        return True
    buffer.append(result)
    return False


class MeasurementStream(Protocol):

    def open(self) -> None:
        """ Open the stream"""

    def close(self) -> None:
        """ Close the stream"""

    def get_stream_id(self) -> int:
        """Return the id of the stream"""

    def get_open_result(self) -> Optional[Tuple[Any, ...]]:
        """Return the response of the transfer that opened the stream or None if there is no response"""

    def due(self) -> int:
        """
        Return the time when the next measurement is expected to be available as monotonic time in nanoseconds.

        If no result is available, this may block while an in-progress sensor-bridge buffer fetch completes.

        :raises RuntimeError: If the stream is not open.
        """

    def get_next_measurement(self) -> Optional[Measurement]:
        """Return the next measurement or None if there is no measurement available.

        The operation does not block. Failed reads are raised as exceptions.

        :raises RuntimeError: If the stream is not open.
        """


class StreamingChannel(Protocol):
    def get_measurement_stream(self, read_measurement: Transfer,
                               measurement_interval_us: int,
                               open_stream: Optional[Transfer] = None,
                               close_stream: Optional[Transfer] = None,
                               first_read_us: int = 0,
                               buffered_samples: int = 100,
                               repeat_tx_data: bool = True) -> MeasurementStream:
        """Create a measurement stream. No data is transferred until the stream is opened.

        :param read_measurement: The transfer that is repeated to read the measurements. It needs to have a response.
        :param measurement_interval_us: The interval between two measurements in microseconds.
        :param open_stream: The transfer that is executed once when the stream is opened.
        :param close_stream: The transfer that is executed once when the stream is closed.
        :param first_read_us: The time in microseconds to wait after opening the stream before reading is started.
        :param buffered_samples: Requested buffer size. The exact buffer capacity and behavior when the buffer is full
            are implementation-specific.
        :param repeat_tx_data: If True, the tx data of read_measurement will be repeated for each measurement until the
            stream is closed. Otherwise, it will be transmitted only once to trigger the measurement.
        """
