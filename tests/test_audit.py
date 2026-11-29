from contextlib import closing
import json
import sqlite3
import subprocess
import sys

from lockorder.demo import demo
from lockorder.evidence import TABLES
from lockorder.store import connect

from .support import LockCase


class Audit(LockCase):
    def test_replay_detects_archived_results_and_each_business_table(self):
        demo(self.conn)
        # The demo completes both transactions; create a current holder for the held_locks probe.
        self.call('begin',tx='later',owner='later',team='finance')
        self.req('later','billing','S')
        # Lease tables are legitimately empty for a lease-free history; only
        # populated projections can expose a deleted-row difference.
        populated = [table for table in TABLES
                     if self.conn.execute(f'SELECT 1 FROM "{table}" LIMIT 1').fetchone()]
        for name, statement in [*[(table,f'DELETE FROM "{table}"') for table in populated],
                                ('last-request','DELETE FROM command_journal WHERE number=(SELECT max(number) FROM command_journal)'),
                                ('changed-result',"UPDATE command_journal SET outcome='{}' WHERE number=1")]:
            with self.subTest(table=name):
                case = self.temp / (name + '.sqlite')
                with closing(sqlite3.connect(case)) as database:
                    self.conn.backup(database)
                    database.execute(statement)
                    database.commit()
                result = subprocess.run([sys.executable,'-B','-m','lockorder','--db',str(case),'audit'],
                                        capture_output=True,text=True,check=False)
                self.assertEqual(result.returncode,1,result.stderr)
                self.assertFalse(json.loads(result.stdout)['verified'])

    def test_snapshot_and_audit_open_database_read_only(self):
        self.two_way()
        before = self.path.read_bytes()
        with closing(connect(self.path,readonly=True)) as conn:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute('DELETE FROM resources')
        for command in ('snapshot','audit'):
            proc = subprocess.run([sys.executable,'-B','-m','lockorder','--db',str(self.path),command],
                                  capture_output=True,text=True,check=False)
            self.assertEqual(proc.returncode,0,proc.stdout)
        self.assertEqual(self.path.read_bytes(),before)
