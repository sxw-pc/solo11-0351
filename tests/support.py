from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect, initialize


class LockCase(unittest.TestCase):
    def setUp(self):
        self.temp = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.temp / 'locks.sqlite'
        self.conn = self.enterContext(closing(connect(self.path)))
        initialize(self.conn)
        self.calls = 0

    def call(self, operation, **args):
        self.calls += 1
        return submit(self.conn, f'call-{self.calls}', operation, args)

    def start(self, tx, importance=0, guarded=False):
        return self.call('begin', tx=tx, owner=tx, team='team-' + tx, importance=importance, guarded=guarded)

    def req(self, tx, resource, mode='X', ticket=None, lease_term=None):
        arguments = dict(tx=tx, owner=tx, resource=resource, mode=mode,
                         ticket=ticket or f'{tx}-{resource}-{mode}')
        if lease_term is not None:
            arguments['lease_term'] = lease_term
        return self.call('acquire', **arguments)

    def scope(self, principal, tx, allow_guarded=False, enabled=True):
        return self.call('authorize', principal=principal, team='team-' + tx,
                         allow_guarded=allow_guarded, enabled=enabled)

    def resolve(self, resolution='r', scan='g', focus='a', principal='lead'):
        return self.call('resolve', resolution=resolution, scan=scan, focus=focus, principal=principal)

    def rows(self, sql):
        return [tuple(row) for row in self.conn.execute(sql)]

    def two_way(self):
        for resource in ('x', 'y'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('a', 4)
        self.start('b', 1, True)
        self.req('a','x')
        self.req('b','y')
        self.call('write', tx='a', owner='a', resource='x', value='retained')
        self.call('write', tx='b', owner='b', resource='y', value='discarded')
        self.req('a','y')
        self.req('b','x')
        return self.call('scan', scan='g')

    def audited(self):
        with closing(connect(self.path, readonly=True)) as conn:
            report = audit(conn)
        self.assertTrue(report['verified'], report)
        self.assertEqual(report['replayed_commands'], self.calls)
