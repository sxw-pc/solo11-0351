"""Execute and archive one original command in the same write transaction."""
import inspect
import json

from . import coordinator, locks, work
from .store import transaction
from .wire import Rejected, encode, fingerprint, name

OPERATIONS = {
    'resource': work.resource,
    'begin': work.begin,
    'acquire': locks.acquire,
    'withdraw': locks.withdraw,
    'write': work.stage,
    'finish': work.finish,
    'authorize': coordinator.authorize,
    'scan': coordinator.scan,
    'resolve': coordinator.resolve,
    'block_open': work.block_open,
    'block_gateway': work.block_gateway,
    'block_allocate': work.block_allocate,
    'block_publish': work.block_publish,
    'block_recover': work.block_recover,
    'block_reclaim_present': work.block_reclaim_present,
}
SIGNATURES = {op: inspect.signature(handler) for op, handler in OPERATIONS.items()}
GENESIS = '0' * 64


def tip(conn):
    row = conn.execute('SELECT last_number, digest FROM journal_tip WHERE singleton=1').fetchone()
    return tuple(row) if row else (0, GENESIS)


def step_digest(previous, number, request_id, operation, arguments, outcome):
    return fingerprint([previous, number, request_id, operation, arguments, outcome])


def decision(conn, operation, arguments):
    if operation not in OPERATIONS or not isinstance(arguments, dict):
        raise Rejected('invalid_command', operation=operation)
    try:
        bound = SIGNATURES[operation].bind(conn, **arguments)
    except TypeError:
        raise Rejected('invalid_arguments', operation=operation) from None
    return OPERATIONS[operation](*bound.args, **bound.kwargs)


def submit(conn, request_id, operation, arguments):
    name(request_id)
    if not isinstance(operation, str):
        raise Rejected('invalid_command')
    args = encode(arguments)
    with transaction(conn, write=True):
        duplicate = conn.execute('SELECT * FROM command_journal WHERE request_id=?', (request_id,)).fetchone()
        if duplicate:
            if duplicate['operation'] != operation or duplicate['arguments'] != args:
                raise Rejected('request_identity_conflict', request_id=request_id)
            return json.loads(duplicate['outcome'])
        conn.execute('SAVEPOINT business')
        try:
            result = decision(conn, operation, arguments)
        except Rejected as error:
            conn.execute('ROLLBACK TO business')
            result = error.result
        conn.execute('RELEASE business')
        last, previous = tip(conn)
        number = last + 1
        outcome = encode(result)
        digest = step_digest(previous, number, request_id, operation, args, outcome)
        conn.execute('INSERT INTO command_journal VALUES (?, ?, ?, ?, ?)', (number, request_id, operation, args, outcome))
        conn.execute('INSERT INTO journal_tip VALUES (1, ?, ?) ON CONFLICT(singleton) '
                     'DO UPDATE SET last_number=excluded.last_number, digest=excluded.digest', (number, digest))
    return result
