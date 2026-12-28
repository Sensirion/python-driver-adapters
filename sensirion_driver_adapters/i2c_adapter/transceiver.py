# (c) Copyright 2026 Sensirion AG, Switzerland

from __future__ import annotations

from typing import Any, Optional, Protocol, Tuple, runtime_checkable


@runtime_checkable
class I2cTransceiver(Protocol):
    """Structural interface of the I²C transceiver API used by I2cConnection."""

    @property
    def API_VERSION(self) -> int:
        """Version of the transceiver interface."""

    @property
    def STATUS_OK(self) -> int:
        """Status value used to indicate a successful transceive."""

    @property
    def channel_count(self) -> Optional[int]:
        """Number of channels, or None for a single-channel transceiver."""

    def transceive(self, slave_address: int, tx_data: Optional[bytes], rx_length: Optional[int],
                   read_delay: float, timeout: float) -> Tuple[int, Any, bytes]:
        """Execute one I²C transceive operation using API version 1."""


class ClosableI2cTransceiver(I2cTransceiver, Protocol):
    """An I²C transceiver whose underlying resource can be closed by its owner."""

    def close(self) -> None:
        """Release the transceiver's resources."""
