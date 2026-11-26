"""Execute the bundled fixture as original business commands."""
import json
from pathlib import Path

from .service import submit


def demo(conn, fixture=None):
    fixture = fixture or Path(__file__).resolve().parents[1] / 'fixtures' / 'cycle.json'
    commands = json.loads(Path(fixture).read_text(encoding='utf-8'))
    outputs = {}
    for request, op, arguments in commands:
        outputs[request] = submit(conn, request, op, arguments)
    return outputs
