"""TICKET-42 for Chapter 7, with the files of the repository, the steps of the coder and what the memories hold."""
from __future__ import annotations

from memory import Remember, digest

TASK = "Fix the missing null check in auth.py"
SYSTEM = ("You are a coding agent working on a small Python repository. Fix the ticket you are given by reading the "
          "relevant files, making the smallest change that fixes it, and running the tests.")

AUTH = '"""User lookup for the login service."""\n\n\ndef load_user(user):\n    return user.name\n'
FIXED = ('"""User lookup for the login service."""\n\n\ndef load_user(user):\n    if user is None:\n'
         '        return None\n    return user.name\n')
TESTS = ('import unittest\nfrom types import SimpleNamespace\n\nfrom auth import load_user\n\n\n'
         'class LoadUserTest(unittest.TestCase):\n    def test_returns_the_name(self):\n'
         '        self.assertEqual(load_user(SimpleNamespace(name="ada")), "ada")\n\n'
         '    def test_missing_user_returns_none(self):\n        self.assertIsNone(load_user(None))\n')

# The coder's steps on TICKET-42, in the shape of the scripted run in the companion runtime.
STEPS = [
    ("user", TASK),
    ("assistant", "I will read auth.py and its tests first. coder called read_file(auth.py), read_file(test_auth.py)"),
    ("tool", AUTH),
    ("tool", TESTS),
    ("assistant", "Now I will run the tests to see the failure. coder called run_tests()"),
    ("tool", "FAILED test_missing_user_returns_none, AttributeError: 'NoneType' object has no attribute 'name'"),
    ("assistant", "load_user reads user.name without checking for None, so I will add a null guard. "
                  "coder called write_file(auth.py)"),
    ("tool", "Wrote 117 characters to auth.py."),
    ("assistant", "I will run the tests again on the patched file. coder called run_tests()"),
    ("tool", "PASSED, Ran 2 tests, OK"),
    ("assistant", "The tests pass. I will ask a reviewer to check the change. coder called request_review()"),
    ("tool", "Approved. The guard returns None for a missing user and the tests pass."),
]

EPISODES = [
    Remember("TICKET-17", "TICKET-17 fixed a missing None check in billing.py, where load_invoice read "
             "invoice.total before checking for None. The fix returned None early and added a test.",
             "TICKET-17", "TICKET-17"),
    Remember("TICKET-31", "TICKET-31 failed to deploy to staging because the tests had not run after the last "
             "change.", "TICKET-31", "TICKET-31"),
]
FACTS = [
    Remember("conventions/missing-values", "Functions that look up a record return None when the record is "
             "missing, and they check their input for None before reading from it.",
             "conventions", "a person", digest("missing values v1")),
    Remember("facts/auth.py", "In auth.py, load_user(user) returns user.name and has no check for None.",
             "auth.py", "TICKET-40", digest(AUTH)),
]
PROCEDURES = [
    Remember("procedures/deploy", "To ship a fix, run the tests, ask for a review with request_review, deploy "
             "once with deploy_to_staging and report with comment_on_ticket.", "runbook", "a person"),
]
