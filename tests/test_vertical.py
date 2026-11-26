from contextlib import closing
import sqlite3

from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect

from .support import LockCase


class Vertical(LockCase):
    def test_flow_cycle_abort_rolls_back_intent_and_regrants_survivor(self):
        graph = self.two_way()
        self.assertEqual(graph['cycles'], [['a', 'b']])
        self.assertEqual([(e['waiter'],e['blocker'],e['basis']) for e in graph['edges']],
                         [('a','b','held'),('b','a','held')])
        self.assertEqual(self.call('finish', tx='a', owner='a')['status'], 'transaction_waiting')
        self.scope('lead','b')
        self.assertEqual(self.resolve('unauthorized')['status'], 'no_authorized_victim')
        self.assertEqual(self.rows('SELECT value FROM resources ORDER BY resource'), [('initial-x',),('initial-y',)])
        self.scope('lead','a')
        self.scope('lead','b',True)
        decision = self.resolve()
        self.assertEqual(decision['victim'], 'b')
        self.assertEqual(decision['regranted'], [dict(ticket='a-y-X', tx='a', resource='y', mode='X')])
        self.assertEqual(self.rows('SELECT tx,state FROM write_intents ORDER BY tx'), [('a','staged'),('b','discarded')])
        self.assertEqual(self.call('finish', tx='b', owner='b')['status'], 'transaction_terminal')
        self.call('write', tx='a', owner='a', resource='y', value='after-transfer')
        self.assertEqual(self.call('finish', tx='a', owner='a')['published'], [
            dict(resource='x',version=1,value='retained'),dict(resource='y',version=1,value='after-transfer')])
        self.audited()

    def test_flow_queue_dependency_closes_cycle_and_withdraw_releases_reader(self):
        self.call('resource', resource='shared', value='v')
        self.start('a')
        self.start('b')
        self.start('c')
        self.start('d')
        self.req('a','shared','S')
        self.req('b','shared','X')
        self.assertEqual(self.req('c','shared','S')['blockers'], [dict(tx='b',basis='queue')])
        self.assertEqual(self.req('a','shared','X')['blockers'], [dict(tx='b',basis='queue'), dict(tx='c',basis='queue')])
        self.req('d','shared','S')
        before = self.call('scan', scan='g')
        self.assertEqual(before['cycles'], [['a','b','c']])
        self.assertNotIn('d', before['cycles'][0])
        self.assertEqual(self.call('withdraw', tx='b', owner='a', ticket='b-shared-X')['status'], 'transaction_not_owned')
        withdrawn = self.call('withdraw',tx='b',owner='b',ticket='b-shared-X')
        self.assertEqual(withdrawn['regranted'], [dict(ticket='c-shared-S',tx='c',resource='shared', mode='S')])
        self.assertEqual(self.resolve()['status'], 'stale_wait_graph')
        self.assertEqual(self.call('scan', scan='fresh')['cycles'], [])
        self.assertEqual(self.resolve('fresh-resolve','fresh')['status'], 'no_cycle_for_focus')
        final = self.call('finish', tx='c', owner='c')
        self.assertEqual([r['ticket'] for r in final['regranted']], ['a-shared-X'])
        self.assertEqual(self.call('write', tx='a', owner='a', resource='shared', value='upgraded')['status'], 'write_staged')
        self.audited()

    def test_flow_same_component_routes_choose_different_authorized_victims(self):
        self.two_way()
        self.scope('warehouse','a')
        self.scope('incident','b',True)
        other_path = self.temp / 'second-authority.sqlite'
        with closing(sqlite3.connect(other_path)) as other:
            self.conn.backup(other)
        common = dict(resolution='same',scan='g',focus='a')
        warehouse = self.call('resolve',principal='warehouse',**common)
        with closing(connect(other_path)) as other:
            incident = submit(other,'same-request','resolve',dict(principal='incident',**common))
            self.assertTrue(audit(other)['verified'])
        self.assertEqual(warehouse['victim'],'a')
        self.assertEqual(warehouse['regranted'][0]['tx'],'b')
        self.assertEqual(incident['victim'],'b')
        self.assertEqual(incident['regranted'][0]['tx'],'a')
        self.audited()

    def test_flow_graph_drift_rejects_old_decision_and_recaptures_different_cycle(self):
        self.two_way()
        self.call('resource',resource='z',value='unmodified')
        self.start('c', 0)
        self.req('c','z')
        self.call('withdraw', tx='b',owner='b',ticket='b-x-X')
        self.req('b','z')
        self.req('c','x')
        for tx in ('a','b','c'):
            self.scope('lead',tx,True)
        self.assertEqual(self.resolve('old')['status'],'stale_wait_graph')
        self.assertEqual(self.call('scan', scan='second')['cycles'], [['a','b','c']])
        self.assertEqual(self.resolve('new','second')['victim'],'c')
        self.assertEqual(self.rows('SELECT tx,state FROM transactions ORDER BY tx'),
                         [('a','active'),('b','active'),('c','aborted')])
        self.assertEqual(self.call('finish',tx='b',owner='b')['published'][0]['value'],'discarded')
        self.assertEqual(self.rows("SELECT tx FROM held_locks WHERE resource='y'"),[('a',)])
        self.audited()
