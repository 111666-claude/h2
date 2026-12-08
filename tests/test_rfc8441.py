"""
Test the RFC 8441 extended connect request support.
"""
from __future__ import annotations

import pytest

import h2.config
import h2.connection
import h2.errors
import h2.events
import h2.exceptions
import h2.settings
from h2.utilities import utf8_encode_headers


class TestRFC8441:
    """
    Tests that the client supports sending an extended connect request
    and the server supports receiving it, but only once the extended
    CONNECT protocol has been negotiated via
    SETTINGS_ENABLE_CONNECT_PROTOCOL.
    """

    headers = [
        (":authority", "example.com"),
        (":path", "/"),
        (":scheme", "https"),
        (":method", "CONNECT"),
        (":protocol", "websocket"),
        ("user-agent", "someua/0.0.1"),
    ]

    headers_bytes = [
        (b":authority", b"example.com"),
        (b":path", b"/"),
        (b":scheme", b"https"),
        (b":method", b"CONNECT"),
        (b":protocol", b"websocket"),
        (b"user-agent", b"someua/0.0.1"),
    ]

    ordinary_connect_headers = [
        (b":method", b"CONNECT"),
        (b":authority", b"example.com:443"),
    ]

    def _server(self) -> h2.connection.H2Connection:
        return h2.connection.H2Connection(
            config=h2.config.H2Configuration(client_side=False),
        )

    def _negotiated_pair(
        self,
    ) -> tuple[h2.connection.H2Connection, h2.connection.H2Connection]:
        """
        Return a (client, server) pair where the server has advertised
        SETTINGS_ENABLE_CONNECT_PROTOCOL=1 and the client has received it.
        """
        client = h2.connection.H2Connection()
        client.initiate_connection()

        server = self._server()
        server.initiate_connection()
        server.update_settings({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })

        server.receive_data(client.data_to_send())
        client.receive_data(server.data_to_send())
        server.receive_data(client.data_to_send())
        return client, server

    @pytest.mark.parametrize("headers", [headers, headers_bytes])
    def test_can_send_headers(self, frame_factory, headers) -> None:
        client, server = self._negotiated_pair()
        client.send_headers(stream_id=1, headers=headers)

        events = server.receive_data(client.data_to_send())
        event = events[0]
        assert isinstance(event, h2.events.RequestReceived)
        assert event.stream_id == 1
        assert event.headers == utf8_encode_headers(headers)

    @pytest.mark.parametrize("headers", [headers, headers_bytes])
    def test_cannot_send_extended_connect_before_negotiation(self, headers) -> None:
        """
        A client must refuse to send an extended CONNECT request before the
        server has sent SETTINGS_ENABLE_CONNECT_PROTOCOL=1.
        """
        client = h2.connection.H2Connection()
        client.initiate_connection()
        client.clear_outbound_data_buffer()

        with pytest.raises(h2.exceptions.ProtocolError):
            client.send_headers(stream_id=1, headers=headers)

        # Nothing may have been emitted, and no stream may have opened.
        assert client.data_to_send() == b""
        assert 1 not in client.streams

    def test_can_send_extended_connect_after_negotiation(self, frame_factory) -> None:
        """
        Once the server's SETTINGS_ENABLE_CONNECT_PROTOCOL=1 has been
        received, sending the extended CONNECT is allowed.
        """
        client, server = self._negotiated_pair()
        client.send_headers(stream_id=1, headers=self.headers_bytes)

        events = server.receive_data(client.data_to_send())
        assert isinstance(events[0], h2.events.RequestReceived)
        assert events[0].headers == self.headers_bytes

    def test_ordinary_connect_not_gated_on_setting(self, frame_factory) -> None:
        """
        Ordinary CONNECT requests keep their original semantics and do not
        require SETTINGS_ENABLE_CONNECT_PROTOCOL on either side.
        """
        client = h2.connection.H2Connection()
        client.initiate_connection()

        server = self._server()
        server.receive_data(client.data_to_send())

        client.send_headers(
            stream_id=1, headers=self.ordinary_connect_headers, end_stream=True,
        )
        events = server.receive_data(client.data_to_send())

        event = events[0]
        assert isinstance(event, h2.events.RequestReceived)
        assert event.stream_id == 1
        assert event.headers == self.ordinary_connect_headers

    def test_server_rejects_extended_connect_when_not_enabled(self, frame_factory) -> None:
        """
        A server that has not enabled SETTINGS_ENABLE_CONNECT_PROTOCOL must
        respond to an extended CONNECT with a stream error, and must not
        emit a RequestReceived event.
        """
        server = self._server()
        server.receive_data(frame_factory.preamble())
        server.clear_outbound_data_buffer()

        f = frame_factory.build_headers_frame(
            self.headers_bytes, flags=["END_STREAM"],
        )
        events = server.receive_data(f.serialize())

        assert not any(isinstance(e, h2.events.RequestReceived) for e in events)
        reset_events = [
            e for e in events if isinstance(e, h2.events.StreamReset)
        ]
        assert len(reset_events) == 1
        assert reset_events[0].stream_id == 1
        assert reset_events[0].error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR
        assert not reset_events[0].remote_reset

        expected_frame = frame_factory.build_rst_stream_frame(
            stream_id=1, error_code=h2.errors.ErrorCodes.PROTOCOL_ERROR,
        )
        assert server.data_to_send() == expected_frame.serialize()

    def test_server_accepts_extended_connect_when_enabled(self, frame_factory) -> None:
        """
        A server that has enabled SETTINGS_ENABLE_CONNECT_PROTOCOL processes
        an extended CONNECT normally.
        """
        server = self._server()
        server.initiate_connection()
        server.update_settings({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })
        server.receive_data(frame_factory.preamble())
        server.clear_outbound_data_buffer()

        f = frame_factory.build_headers_frame(
            self.headers_bytes, flags=["END_STREAM"],
        )
        events = server.receive_data(f.serialize())

        event = events[0]
        assert isinstance(event, h2.events.RequestReceived)
        assert event.stream_id == 1
        assert event.headers == self.headers_bytes

    def test_server_rejects_extended_connect_split_frames(self, frame_factory) -> None:
        """
        Feeding the same HEADERS frame to an unenabled server in small
        chunks must produce the same stream error as a single read.
        """
        server = self._server()
        server.receive_data(frame_factory.preamble())
        server.clear_outbound_data_buffer()

        f = frame_factory.build_headers_frame(
            self.headers_bytes, flags=["END_STREAM"],
        )
        data = f.serialize()

        events = []
        for i in range(0, len(data), 3):
            events.extend(server.receive_data(data[i:i + 3]))

        assert not any(isinstance(e, h2.events.RequestReceived) for e in events)
        reset_events = [
            e for e in events if isinstance(e, h2.events.StreamReset)
        ]
        assert len(reset_events) == 1
        assert reset_events[0].error_code == h2.errors.ErrorCodes.PROTOCOL_ERROR

        expected_frame = frame_factory.build_rst_stream_frame(
            stream_id=1, error_code=h2.errors.ErrorCodes.PROTOCOL_ERROR,
        )
        assert server.data_to_send() == expected_frame.serialize()

    def test_server_accepts_extended_connect_split_frames(self, frame_factory) -> None:
        """
        Chunked delivery of a valid extended CONNECT to an enabled server
        still produces exactly one RequestReceived.
        """
        server = self._server()
        server.initiate_connection()
        server.update_settings({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })
        server.receive_data(frame_factory.preamble())
        server.clear_outbound_data_buffer()

        f = frame_factory.build_headers_frame(
            self.headers_bytes, flags=["END_STREAM"],
        )
        data = f.serialize()

        events = []
        for i in range(0, len(data), 3):
            events.extend(server.receive_data(data[i:i + 3]))

        request_events = [
            e for e in events if isinstance(e, h2.events.RequestReceived)
        ]
        assert len(request_events) == 1
        assert request_events[0].headers == self.headers_bytes

    def test_server_ordinary_connect_still_validated(self, frame_factory) -> None:
        """
        With the setting enabled, ordinary CONNECT requests are unaffected
        and the existing header validation still applies.
        """
        server = self._server()
        server.initiate_connection()
        server.update_settings({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })
        server.receive_data(frame_factory.preamble())
        server.clear_outbound_data_buffer()

        f = frame_factory.build_headers_frame(
            self.ordinary_connect_headers, flags=["END_STREAM"],
        )
        events = server.receive_data(f.serialize())

        event = events[0]
        assert isinstance(event, h2.events.RequestReceived)
        assert event.headers == self.ordinary_connect_headers


class TestEnableConnectProtocolSetting:
    """
    Tests for the SETTINGS_ENABLE_CONNECT_PROTOCOL value rules: only 0 and
    1 are allowed, and 1 cannot be retracted to 0.
    """

    def test_cannot_retract_enable_connect_protocol_locally(self) -> None:
        conn = h2.connection.H2Connection()
        conn.initiate_connection()
        conn.update_settings({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })

        with pytest.raises(h2.exceptions.InvalidSettingsValueError):
            conn.update_settings({
                h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 0,
            })

    def test_cannot_retract_enable_connect_protocol_from_peer(self, frame_factory) -> None:
        """
        A peer that sends SETTINGS_ENABLE_CONNECT_PROTOCOL=1 and then
        retracts it to 0 must be treated as a connection error.
        """
        conn = h2.connection.H2Connection()
        conn.initiate_connection()
        conn.clear_outbound_data_buffer()

        f = frame_factory.build_settings_frame({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 1,
        })
        conn.receive_data(f.serialize())

        f = frame_factory.build_settings_frame({
            h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: 0,
        })
        with pytest.raises(h2.exceptions.ProtocolError):
            conn.receive_data(f.serialize())

    @pytest.mark.parametrize("value", [-1, 2, 4096])
    def test_invalid_enable_connect_protocol_values_rejected(self, value) -> None:
        conn = h2.connection.H2Connection()
        conn.initiate_connection()

        with pytest.raises(h2.exceptions.InvalidSettingsValueError):
            conn.update_settings({
                h2.settings.SettingCodes.ENABLE_CONNECT_PROTOCOL: value,
            })
