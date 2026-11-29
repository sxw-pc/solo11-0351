import argparse
from contextlib import closing
import json
import sqlite3
import sys

from .blocks import attach_block_adapter, detach_block_adapter
from .demo import demo
from .evidence import audit, snapshot, TABLES
from .service import OPERATIONS, submit
from .store import connect, initialize
from .wire import Rejected


def parser():
    cli = argparse.ArgumentParser(description='Manage distributed lock requests and deadlock recovery offline.')
    cli.add_argument('--db', required=True, help='SQLite catalog path')
    cli.add_argument('--block-db', help='separate SQLite file for the external block allocator adapter')
    commands = cli.add_subparsers(dest='command', required=True)
    invoke = commands.add_parser('command', help='submit an original command with a stable request identifier')
    invoke.add_argument('operation', choices=OPERATIONS)
    invoke.add_argument('request_id')
    invoke.add_argument('arguments', type=json.loads, help='one JSON object')
    sample = commands.add_parser('demo', help='apply a fixture to a new or previously demoed database')
    sample.add_argument('--fixture')
    display = commands.add_parser('snapshot', help='read stored business projections')
    display.add_argument('table', choices=TABLES, nargs='?')
    commands.add_parser('audit', help='execute original commands against empty storage')
    return cli


def main(argv=None):
    args = parser().parse_args(argv)
    readonly = args.command in ('snapshot', 'audit')
    try:
        with closing(connect(args.db, readonly=readonly)) as conn:
            if not readonly:
                initialize(conn)
            block_adapter = None
            if args.block_db:
                block_adapter = attach_block_adapter(conn, args.block_db)
            if args.command == 'demo':
                result = demo(conn, args.fixture)
            elif args.command == 'snapshot':
                result = snapshot(conn, args.table)
            elif args.command == 'audit':
                result = audit(conn)
            else:
                result = submit(conn, args.request_id, args.operation, args.arguments)
            if block_adapter is not None:
                detach_block_adapter(conn)
    except (Rejected, OSError, sqlite3.Error, ValueError) as exc:
        result = exc.result if isinstance(exc, Rejected) else {'error': str(exc)}
        if args.command == 'audit':
            result = {'verified': False, 'differences': [result]}
        print(json.dumps(result, sort_keys=True))
        return 1
    print(json.dumps(result, sort_keys=True))
    return int(args.command == 'audit' and not result['verified'])
