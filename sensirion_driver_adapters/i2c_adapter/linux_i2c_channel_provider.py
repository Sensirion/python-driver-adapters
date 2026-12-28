# (c) Copyright 2023 Sensirion AG, Switzerland

import logging
import time
from functools import partial
from typing import List, Optional, Tuple

from sensirion_i2c_driver import I2cConnection, LinuxI2cTransceiver

from sensirion_driver_adapters.channel_provider import I2cChannelProvider
from sensirion_driver_adapters.i2c_adapter.i2c_channel import I2cChannel
from sensirion_driver_adapters.i2c_adapter.i2c_streaming_channel import (
    I2cStreamingChannel,
)
from sensirion_driver_adapters.i2c_adapter.polling_measurement_stream import (
    I2cScheduler,
    PollingMeasurementStream,
)
from sensirion_driver_adapters.streaming_channel import MeasurementStream

log = logging.getLogger(__name__)


class LinuxI2cChannelProvider(I2cChannelProvider):
    """Create a channel that is using a I2cConnection to communicate with a sensor over Linux i2c device."""

    def __init__(self, linux_device: str, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._linux_i2c_device = linux_device
        self._i2c_transceiver: Optional[I2cScheduler] = None
        self._streams: List[MeasurementStream] = []

    def release_channel_resources(self):
        """Free up all resources that where acquired when initializing the channel"""
        for stream in self._streams:
            try:
                stream.close()
            except Exception:  # noqa: a failing sensor must not prevent the release of the remaining resources
                log.exception("Closing the measurement stream failed")
        self._streams.clear()
        if self._i2c_transceiver is not None:
            self._i2c_transceiver.close()
        self._i2c_transceiver = None
        self._linux_i2c_device = None

    def prepare_channel(self):
        """Initialize a concrete channel object that operates on a Linux i2c device."""
        # all channels and streams share the scheduler; it is the only one that accesses the bus
        self._i2c_transceiver = I2cScheduler(LinuxI2cTransceiver(device_file=self._linux_i2c_device))
        time.sleep(0.1)

    def get_channel(self, slave_address: int,
                    crc_parameters: Optional[Tuple[int, int, int, int]]) -> I2cStreamingChannel:
        """
        Create and return an initialized channel based on an Linux I2c device.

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
        return I2cStreamingChannel(partial(self._create_measurement_stream, i2c_channel), i2c_channel=i2c_channel)

    def _create_measurement_stream(self, i2c_channel: I2cChannel, **kwargs) -> MeasurementStream:
        stream = PollingMeasurementStream(self._i2c_transceiver, i2c_channel, **kwargs)
        self._streams.append(stream)
        return stream
