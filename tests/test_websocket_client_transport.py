import asyncio
from types import SimpleNamespace

import pytest

from pipecat.frames.frames import InputAudioRawFrame, StartFrame
from pipecat.transports.websocket.client import (
    WebsocketClientInputTransport,
    WebsocketClientParams,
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
