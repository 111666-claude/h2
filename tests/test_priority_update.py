"""
Tests for the RFC 9218 PRIORITY_UPDATE frame (frame type 0x10).
"""
from __future__ import annotations

import pytest

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions


class TestPriorityUpdate:
    """
    Tests for receiving RFC 9218 PRIORITY_UPDATE frames.
    """

    server_config = h2.config.H2Configuration(client_side=False)
    client_config = h2.config.H2Configuration(client_side=True)

    # A complete PRIORITY_UPDATE frame: length 7, type 0x10, no flags,
    # stream 0, prioritized stream ID 1, Priority Field Value "u=0".
    valid_frame = bytes.fromhex("00000710000000000000000001753d30")

    def _server_connection(self, frame_factory) -> h2.connection.H2Connection:
        c = h2.connection.H2Connection(config=self.server_config)
        c.initiate_connection()
        c.receive_data(frame_factory.preamble())
        c.clear_outbound_data_buffer()
        return c

    def test_receive_priority_update(self, frame_factory) -> None:
        """
        A well-formed PRIORITY_UPDATE frame produces a typed
        PriorityUpdateReceived event carrying the prioritized stream ID and
        the raw Priority Field Value.
        """
        c = self._server_connection(frame_factory)

        events = c.receive_data(self.valid_frame)

        assert len(events) == 1
        event = events[0]
        assert isinstance(event, h2.events.PriorityUpdateReceived)
        assert event.stream_id == 1
        assert event.value == b"u=0"

    @pytest.mark.parametrize("chunk_size", [1, 2, 5, 9])
    def test_receive_priority_update_fragmented(self, frame_factory, chunk_size) -> None:
        """
        Arbitrary network fragmentation of the frame does not change the
        resulting event.
        """
        c = self._server_connection(frame_factory)

        events = []
        for i in range(0, len(self.valid_frame), chunk_size):
            events.extend(c.receive_data(self.valid_frame[i:i + chunk_size]))

        assert len(events) == 1
        event = events[0]
        assert isinstance(event, h2.events.PriorityUpdateReceived)
        assert event.stream_id == 1
        assert event.value == b"u=0"

    def test_priority_update_may_reference_unopened_stream(self, frame_factory) -> None:
        """
        PRIORITY_UPDATE may arrive before the stream it references.
        """
        c = self._server_connection(frame_factory)

        # Stream 101 has never been opened.
        frame = bytes.fromhex("00000710000000000000000065753d30")
        events = c.receive_data(frame)

        assert len(events) == 1
        event = events[0]
        assert isinstance(event, h2.events.PriorityUpdateReceived)
        assert event.stream_id == 101
        assert event.value == b"u=0"

    def test_priority_update_on_nonzero_stream_is_connection_error(self, frame_factory) -> None:
        """
        A PRIORITY_UPDATE frame with a non-zero stream ID in the frame
        header is a connection error of type PROTOCOL_ERROR.
        """
        c = self._server_connection(frame_factory)

        # Same as the valid frame, but the frame header stream ID is 1.
        frame = bytes.fromhex("00000710000000000100000001753d30")
        with pytest.raises(h2.exceptions.ProtocolError) as exc_info:
            c.receive_data(frame)

        assert exc_info.value.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

    def test_priority_update_zero_prioritized_stream_id_is_connection_error(self, frame_factory) -> None:
        """
        A PRIORITY_UPDATE frame with a prioritized stream ID of 0 is a
        connection error of type PROTOCOL_ERROR.
        """
        c = self._server_connection(frame_factory)

        frame = bytes.fromhex("00000710000000000000000000753d30")
        with pytest.raises(h2.exceptions.ProtocolError) as exc_info:
            c.receive_data(frame)

        assert exc_info.value.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

    def test_priority_update_short_payload_is_connection_error(self, frame_factory) -> None:
        """
        A PRIORITY_UPDATE frame with a payload shorter than 4 bytes is a
        connection error of type FRAME_SIZE_ERROR.
        """
        c = self._server_connection(frame_factory)

        # Truncated sample: only 3 bytes of payload.
        frame = bytes.fromhex("000003100000000000000000")
        with pytest.raises(h2.exceptions.ProtocolError) as exc_info:
            c.receive_data(frame)

        assert exc_info.value.error_code == h2.errors.ErrorCodes.FRAME_SIZE_ERROR

    def test_client_receiving_priority_update_is_connection_error(self, frame_factory) -> None:
        """
        Servers MUST NOT send PRIORITY_UPDATE frames: a client receiving
        one treats it as a connection error of type PROTOCOL_ERROR.
        """
        c = h2.connection.H2Connection(config=self.client_config)
        c.initiate_connection()
        c.clear_outbound_data_buffer()

        with pytest.raises(h2.exceptions.ProtocolError) as exc_info:
            c.receive_data(self.valid_frame)

        assert exc_info.value.error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR
