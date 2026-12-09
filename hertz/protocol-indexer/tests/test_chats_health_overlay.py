"""The standalone connector health overlay must stay identical to compose.chats.yaml."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).parents[1]


def tracked_healthcheck():
    text = (ROOT / "compose.chats.yaml").read_text()
    block = text.split("\n  chats-connector:\n", 1)[1].split("\n    healthcheck:\n", 1)[1]
    fields = {}
    for line in block.splitlines():
        match = re.fullmatch(r"      (\w+): (.+)", line)
        if not match:
            break
        fields[match[1]] = match[2]
    return fields


class ChatsHealthOverlayTests(unittest.TestCase):
    def test_overlay_matches_tracked_connector_healthcheck(self):
        overlay = json.loads((ROOT / "compose.chats-connector-health.yaml").read_text())
        self.assertEqual(set(overlay["services"]), {"chats-connector"})
        self.assertEqual(set(overlay["services"]["chats-connector"]), {"healthcheck"})
        check = overlay["services"]["chats-connector"]["healthcheck"]
        tracked = tracked_healthcheck()
        self.assertEqual(tracked["test"], "[" + ", ".join(check["test"]) + "]")
        for key in ("interval", "timeout", "retries", "start_period"):
            self.assertEqual(tracked[key], str(check[key]), key)


if __name__ == "__main__":
    unittest.main()
