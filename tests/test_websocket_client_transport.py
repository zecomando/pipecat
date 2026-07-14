import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from pipecat.frames.frames import InputAudioRawFrame, StartFrame
from pipecat.transports.websocket.client import (
    WebsocketClientCallbacks,
    WebsocketClientInputTransport,
    WebsocketClientParams,
    WebsocketClientSession,
)


@pytest.mark.asyncio
async def test_input_queue_is_ready_before_websocket_connects():
    input_transport = None

    async def connect():
        await input_transport.push_audio_frame(
            InputAudioRawFrame(b"\x00\x00", sample_rate=8000, num_channels=1)
        )

    session = SimpleNamespace(connect=connect)
    input_transport = WebsocketClientInputTransport(
        transport=SimpleNamespace(),
        session=session,
        params=WebsocketClientParams(
            audio_in_enabled=True,
            audio_in_sample_rate=8000,
            serializer=None,
        ),
    )

    async def set_transport_ready(_frame):
        input_transport._audio_in_queue = asyncio.Queue()

    input_transport.set_transport_ready = set_transport_ready

    await input_transport.start(StartFrame(audio_in_sample_rate=8000))

    queued = input_transport._audio_in_queue.get_nowait()
    assert isinstance(queued, InputAudioRawFrame)


@pytest.mark.asyncio
async def test_session_connect_is_idempotent_when_called_concurrently():
    websocket = SimpleNamespace()
    on_connected = AsyncMock()
    callbacks = WebsocketClientCallbacks(
        on_connected=on_connected,
        on_disconnected=AsyncMock(),
        on_message=AsyncMock(),
    )
    session = WebsocketClientSession(
        "wss://media.example.test/session",
        WebsocketClientParams(),
        callbacks,
        "test-transport",
    )
    created_tasks = []

    def create_task(coroutine, _name):
        created_tasks.append(coroutine)
        coroutine.close()
        return SimpleNamespace()

    await session.setup(SimpleNamespace(create_task=create_task))

    async def delayed_connect(**_kwargs):
        await asyncio.sleep(0.01)
        return websocket

    with patch(
        "pipecat.transports.websocket.client.websocket_connect",
        new=AsyncMock(side_effect=delayed_connect),
    ) as connect:
        await asyncio.gather(session.connect(), session.connect())

    connect.assert_awaited_once()
    on_connected.assert_awaited_once_with(websocket)
    assert len(created_tasks) == 1
