"""Exercise the same SDK, model fixture and assertions against either app server."""

import argparse
import asyncio
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
SDK = HERE.parents[2] / "sdk/python"
sys.path[:0] = [str(SDK / "src"), str(SDK / "tests")]

from app_server_harness import AppServerHarness, ev_response_created, sse
from app_server_helpers import agent_message_texts, streaming_response
from openai_codex import AsyncCodex, Codex, CodexConfig
from openai_codex.errors import InvalidParamsError, InvalidRequestError
from openai_codex.generated.v2_all import (
    AgentMessageDeltaNotification,
    TurnCompletedNotification,
    TurnStatus,
)


@contextmanager
def launch(target, harness):
    if target == "native":
        yield harness.app_server_config()
        return

    import test

    with test.fixture() as server, TemporaryDirectory() as volume, test.host(
        server, volume, extra_env={"RESPONSES_URL": harness.responses.url + "/v1/responses"}
    ) as url:
        yield CodexConfig(
            launch_args_override=(sys.executable, str(HERE / "wasix_stdio.py")),
            env={"CODEX_WASIX_URL": url, "CODEX_WASIX_JWT": test.TEST_TOKEN},
        )


def contract(target, config, responses):
    responses.enqueue_sse(streaming_response("r1", "msg1", ["first ", "answer"]))
    with Codex(config) as client:
        try:
            client.thread_resume("invalid-thread-id")
        except (InvalidParamsError, InvalidRequestError) as error:
            # Known wire difference. Pin the mapped SDK error on both sides.
            expected = (
                (InvalidRequestError, -32600)
                if target == "native"
                else (InvalidParamsError, -32602)
            )
            assert (type(error), error.code) == expected and error.message
        else:
            raise AssertionError("invalid thread ID was accepted")

        thread = client.thread_start()
        turn = thread.turn("first prompt")
        events = list(turn.stream())
        deltas = [
            e.payload.delta
            for e in events
            if isinstance(e.payload, AgentMessageDeltaNotification)
        ]
        assert "".join(deltas) == "first answer", deltas
        assert agent_message_texts(events) == ["first answer"]
        completed = [
            e.payload.turn for e in events if isinstance(e.payload, TurnCompletedNotification)
        ]
        assert [(t.id, t.status) for t in completed] == [(turn.id, TurnStatus.completed)]

    # A new SDK client creates a new stdio process or WebSocket. Require saved
    # history on both the client and model side, not just a successful resume RPC.
    with Codex(config) as client:
        resumed = client.thread_resume(thread.id)
        assert resumed.id == thread.id
        assert [t.id for t in resumed.read(include_turns=True).thread.turns] == [turn.id]
        # Leave the stream open with no terminal event. Only the interrupt
        # can complete this turn cleanly.
        responses.enqueue_sse(sse([ev_response_created("r2")]), delay_between_events_s=30)
        interrupted = resumed.turn("second prompt")
        request = responses.wait_for_requests(2, timeout_s=15)[1]
        assert request.message_input_texts("user")[-2:] == ["first prompt", "second prompt"]
        interrupted.interrupt()
        assert interrupted.run().status == TurnStatus.interrupted

        responses.enqueue_assistant_message("recovered", response_id="r3")
        assert resumed.run("after interrupt").final_response == "recovered"


async def async_contract(config, responses):
    responses.enqueue_sse(streaming_response("r4", "msg4", ["async ", "answer"]))
    async with AsyncCodex(config) as client:
        thread = await client.thread_start()
        turn = await thread.turn("async prompt")
        events = [event async for event in turn.stream()]
        assert agent_message_texts(events) == ["async answer"]
        assert "".join(
            e.payload.delta
            for e in events
            if isinstance(e.payload, AgentMessageDeltaNotification)
        ) == "async answer"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("native", "wasix", "both"))
    target = parser.parse_args().target
    for runtime in ("native", "wasix") if target == "both" else (target,):
        with TemporaryDirectory() as tmp, AppServerHarness(Path(tmp)) as harness:
            with launch(runtime, harness) as config:
                contract(runtime, config, harness.responses)
                asyncio.run(async_contract(config, harness.responses))
        print(f"{runtime} SDK, RPC error, streaming, resume and interrupt checks passed")
