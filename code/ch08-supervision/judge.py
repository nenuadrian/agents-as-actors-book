"""The reviewer as a judge of the diff and the test output."""
import asyncio
import json
from dataclasses import dataclass

from kernel import Actor, ActorSystem

JUDGE_PROMPT = (
    "You review a change that another agent made for TICKET-42, 'Fix the "
    "missing null check in auth.py'. Judge the diff and the test output "
    "below, and not the account the agent gives of them. Reply with JSON "
    'of the form {"approve": true or false, "reason": "one sentence"}.')


@dataclass(frozen=True)
class Review:
    diff: str
    tests: str  # the output of /tools/run_tests, from the transcript


@dataclass(frozen=True)
class Verdict:
    approve: bool
    reason: str


class Judge(Actor):
    def __init__(self, model):
        self.model = model

    async def receive(self, review: Review) -> Verdict:
        prompt = (f"{JUDGE_PROMPT}\n\nDiff:\n{review.diff}\n\n"
                  f"Test output:\n{review.tests}")
        try:
            reply = await self.model.ask(prompt, timeout=30.0)
            answer = json.loads(reply)
            return Verdict(answer["approve"] is True, str(answer["reason"]))
        except (asyncio.TimeoutError, ValueError, KeyError,
                TypeError) as error:
            reason = f"no usable verdict, {type(error).__name__}"
            return Verdict(False, reason)  # fails closed


class ScriptedModel(Actor):
    """A stand-in for /models/main that gives canned replies in turn."""

    def __init__(self, replies: list[str]):
        self.replies = replies

    async def receive(self, prompt: str) -> str:
        return self.replies.pop(0)


GOOD = "def load_user(user):\n+    if user is None:\n+        return None"
WRONG = ("def load_session(session):\n"
         "+    if session is None:\n+        return None")
REPLIES = [
    '{"approve": true, "reason": "load_user returns None when no user"}',
    '{"approve": false, "reason": "the guard went into load_session"}',
    "Looks good to me, the tests pass.",
]


async def main() -> None:
    system = await ActorSystem().start()
    model = system.spawn(lambda: ScriptedModel(list(REPLIES)), "main")
    judge = system.spawn(lambda: Judge(model), "judge")
    for label, diff in [("guard in load_user", GOOD),
                        ("guard in load_session", WRONG),
                        ("guard in load_user", GOOD)]:
        verdict = await judge.ask(Review(diff, "4 passed"))
        decision = "approve" if verdict.approve else "reject"
        print(f"{label:<22} {decision:<8} {verdict.reason}")
    await system.shutdown()


asyncio.run(main())
