# (c) Copyright 2026 Sensirion AG, Switzerland
from typing import Callable, Optional

from sensirion_driver_adapters.i2c_adapter.i2c_channel import I2cChannel
from sensirion_driver_adapters.streaming_channel import (
    MeasurementStream,
    StreamingChannel,
)
from sensirion_driver_adapters.transfer import Transfer


class I2cStreamingChannel(I2cChannel, StreamingChannel):
    """An I2cChannel that is also able to create measurement streams."""

    def __init__(self,
                 create_measurement_stream: Callable[..., MeasurementStream],
                 i2c_channel: I2cChannel) -> None:
        """
        Initialize the streaming channel.

        :param create_measurement_stream:
            Factory that is called with the arguments of get_measurement_stream as keyword arguments.
        :param i2c_channel:
            The channel that defines the connection, the slave address and the crc.
        """
        super().__init__(i2c_channel._connection,  # noqa: protected-access
                         slave_address=i2c_channel._slave_address,  # noqa: protected-access
                         crc=i2c_channel._crc)  # noqa: protected-access
        self._create_measurement_stream = create_measurement_stream

    def get_measurement_stream(self, read_measurement: Transfer,
                               measurement_interval_us: int,
                               open_stream: Optional[Transfer] = None,
                               close_stream: Optional[Transfer] = None,
                               first_read_us: int = 0,
                               buffered_samples: int = 100,
                               repeat_tx_data: bool = True) -> MeasurementStream:
        return self._create_measurement_stream(read_measurement=read_measurement,
                                               measurement_interval_us=measurement_interval_us,
                                               open_stream=open_stream,
                                               close_stream=close_stream,
                                               first_read_us=first_read_us,
                                               buffered_samples=buffered_samples,
                                               repeat_tx_data=repeat_tx_data)
