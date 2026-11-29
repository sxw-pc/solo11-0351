"""Execute the bundled fixture as original business commands."""
import json
from pathlib import Path

from .service import submit

# An extra positioned-resource workflow appended after the cycle fixture so the
# predicate/index tables carry durable rows for snapshot and audit coverage.
POSITIONED_COMMANDS = [
    ['pos-begin', 'begin', {'tx': 'stow', 'owner': 'sara', 'team': 'warehouse', 'importance': 2}],
    ['pos-read', 'read_range', {'tx': 'stow', 'owner': 'sara', 'namespace': 'bins',
                                'lo': 10, 'hi': 20, 'ticket': 'STOW-RANGE'}],
    ['pos-lock', 'acquire_position', {'tx': 'stow', 'owner': 'sara', 'namespace': 'bins',
                                      'position': 15, 'mode': 'X', 'ticket': 'STOW-P15'}],
    ['pos-place', 'place', {'tx': 'stow', 'owner': 'sara', 'namespace': 'bins',
                            'position': 15, 'value': 'crate:alpha'}],
    ['pos-move-lock', 'acquire_position', {'tx': 'stow', 'owner': 'sara', 'namespace': 'bins',
                                           'position': 16, 'mode': 'X', 'ticket': 'STOW-P16'}],
    ['pos-move', 'move_position', {'tx': 'stow', 'owner': 'sara', 'namespace': 'bins',
                                   'source': 15, 'target': 16, 'value': 'crate:alpha-16'}],
    ['pos-finish', 'finish', {'tx': 'stow', 'owner': 'sara'}],
    # An active scanning transaction leaves durable range/point holds and
    # predicate revision evidence after the committed workflow settles.
    ['scan-begin', 'begin', {'tx': 'census', 'owner': 'carl', 'team': 'auditors', 'importance': 1}],
    ['scan-range', 'read_range', {'tx': 'census', 'owner': 'carl', 'namespace': 'bins',
                                  'lo': 0, 'hi': 16, 'ticket': 'CENSUS-RANGE'}],
    ['scan-range-members', 'read_range', {'tx': 'census', 'owner': 'carl', 'namespace': 'bins',
                                          'lo': 16, 'hi': 32, 'ticket': 'CENSUS-RANGE-16'}],
    ['scan-point', 'acquire_position', {'tx': 'census', 'owner': 'carl', 'namespace': 'bins',
                                        'position': 40, 'mode': 'S', 'ticket': 'CENSUS-P40'}],
]


def demo(conn, fixture=None):
    fixture = fixture or Path(__file__).resolve().parents[1] / 'fixtures' / 'cycle.json'
    commands = json.loads(Path(fixture).read_text(encoding='utf-8'))
    outputs = {}
    for request, op, arguments in commands:
        outputs[request] = submit(conn, request, op, arguments)
    for request, op, arguments in POSITIONED_COMMANDS:
        outputs[request] = submit(conn, request, op, arguments)
    return outputs
