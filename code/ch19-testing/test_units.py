"""Unit tests of the kind written by hand, with one fault at a moment the author chose."""

from sim import Fault, simulate
from ticket import Settings

BUGGY = Settings(subagent_restart="temporary")  # the reviewer the prototype first had


def test_the_ticket_ends_with_one_deployment_and_one_comment(settings=BUGGY):
    assert simulate(0, [], settings=settings).ok


def test_a_crashed_model_restarts_and_the_coder_asks_again(settings=BUGGY):
    crash = Fault(1.0, "crash_model", "/models/main")
    assert simulate(0, [crash], settings=settings).ok


def test_a_crashed_tool_restarts_and_the_call_runs_again(settings=BUGGY):
    crash = Fault(4.0, "crash_tool", "/tools/run_tests")
    assert simulate(0, [crash], settings=settings).ok


def test_a_crashed_session_resumes_from_the_journal(settings=BUGGY):
    crash = Fault(6.0, "crash_session", "/sessions/TICKET-42")
    assert simulate(0, [crash], settings=settings).ok


def test_a_lost_acknowledgment_does_not_repeat_the_deployment(settings=BUGGY):
    lost = Fault(0.5, "lose_ack", "/tools/deploy_to_staging")
    assert simulate(0, [lost], settings=settings).ok


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_")]
    for test in tests:
        test()
    print(f"{len(tests)} unit tests passed")
