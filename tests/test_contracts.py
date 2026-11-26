from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import random
from threading import Barrier

from lockorder.graph import cycles
from lockorder.service import submit
from lockorder.store import connect
from lockorder.wire import Rejected

from .support import LockCase


class Contracts(LockCase):
    def test_shared_cohort_is_granted_before_queued_writer(self):
        self.call('resource',resource='x',value='v')
        for tx in 'abcde':
            self.start(tx)
        self.req('a','x')
        self.req('b','x','S')
        self.req('c','x','S')
        self.req('d','x')
        self.req('e','x','S')
        out = self.call('finish',tx='a',owner='a')
        self.assertEqual([row['tx'] for row in out['regranted']], ['b','c'])
        self.assertEqual(self.call('finish',tx='b',owner='b')['regranted'],[])
        out = self.call('finish',tx='c',owner='c')
        self.assertEqual([row['tx'] for row in out['regranted']], ['d'])
        self.assertEqual(self.call('finish',tx='d',owner='d')['regranted'][0]['tx'],'e')
        self.audited()

    def test_resource_write_requires_exclusive_lock_and_owner(self):
        self.call('resource',resource='x',value='v')
        self.start('a')
        self.assertEqual(self.call('resource',resource='x',value='wrong')['status'],'resource_exists')
        self.assertEqual(self.call('begin',tx='a',owner='b',team='other')['status'],'transaction_identity_used')
        self.req('a','x','S')
        self.assertEqual(self.call('write',tx='a',owner='a',resource='x',value='wrong')['status'],'exclusive_lock_required')
        self.req('a','x','X')
        self.assertEqual(self.call('write',tx='a',owner='b',resource='x',value='wrong')['status'],'transaction_not_owned')
        self.call('write',tx='a',owner='a',resource='x',value='first')
        self.call('write',tx='a',owner='a',resource='x',value='second')
        self.assertEqual(self.call('finish',tx='a',owner='a')['published'],[dict(resource='x',version=1,value='second')])
        self.assertEqual(self.rows('SELECT old_value,new_value FROM committed_writes'),[('v','second')])
        self.audited()

    def test_ticket_and_request_identity_are_independent(self):
        self.call('resource',resource='x',value='v')
        self.start('a')
        args = dict(tx='a',owner='a',resource='x',mode='X',ticket='reused')
        grant = submit(self.conn,'identity','acquire',args)
        self.assertEqual(grant,submit(self.conn,'identity','acquire',args))
        with self.assertRaises(Rejected):
            submit(self.conn,'identity','acquire',{**args,'mode':'S'})
        self.assertEqual(self.call('acquire',**args)['status'],'ticket_already_used')
        self.assertEqual(self.call('acquire',**{**args,'ticket':'already-x'})['status'],'already_held')
        self.assertEqual(self.rows('SELECT ticket,state FROM lock_requests ORDER BY sequence'),
                         [('reused','granted'),('already-x','satisfied')])
        self.calls += 1
        self.audited()

    def test_revocation_and_admission_tiebreak(self):
        self.call('resource',resource='x',value='x')
        self.call('resource',resource='y',value='y')
        self.start('z',3)
        self.start('a',3)
        self.req('z','x'); self.req('a','y'); self.req('a','x'); self.req('z','y')
        self.call('scan',scan='g')
        self.scope('lead','z')
        self.scope('lead','a')
        self.scope('lead','a',enabled=False)
        self.scope('lead','z',enabled=False)
        self.assertEqual(self.resolve('revoked')['status'],'no_authorized_victim')
        self.scope('lead','z')
        self.scope('lead','a')
        self.assertEqual(self.resolve()['victim'],'a')
        self.audited()

    def test_unrelated_cycle_cannot_supply_victim(self):
        for ordinal, tx in enumerate('abcd'):
            self.call('resource',resource=tx,value=str(ordinal))
            self.start(tx)
            self.req(tx,tx)
        for tx, resource in [('a','b'),('b','a'),('c','d'),('d','c')]:
            self.req(tx,resource)
        self.assertEqual(self.call('scan',scan='g')['cycles'],[['a','b'],['c','d']])
        self.scope('lead','c')
        self.assertEqual(self.resolve('bad')['status'],'no_authorized_victim')
        self.assertEqual(self.resolve('valid',focus='c')['victim'],'c')
        self.assertEqual(self.call('scan',scan='remaining')['cycles'],[['a','b']])
        self.audited()

    def test_two_concurrent_resolvers_can_abort_only_once(self):
        self.two_way()
        self.scope('lead','b',True)
        barrier = Barrier(2)

        def resolve(identity):
            with closing(connect(self.path)) as conn:
                barrier.wait(5)
                return submit(conn,identity,'resolve',dict(resolution=identity,scan='g',focus='a',principal='lead'))['status']

        with ThreadPoolExecutor(max_workers=2) as pool:
            result = sorted(pool.map(resolve,['race-a','race-b']))
        self.calls += 2
        self.assertEqual(result,['stale_wait_graph','victim_aborted'])
        self.assertEqual(self.rows("SELECT tx FROM transactions WHERE state='aborted'"),[('b',)])
        self.audited()

    def test_scc_matches_independent_reachability_oracle(self):
        rng = random.Random(14)
        for _ in range(40):
            nodes = tuple('abcdefghi')
            links = {(left,right) for left in nodes for right in nodes if rng.randrange(8) == 0}
            reachable = {node:{node} for node in nodes}
            for left, right in links:
                reachable[left].add(right)
            for pivot in nodes:
                for node in nodes:
                    if pivot in reachable[node]:
                        reachable[node].update(reachable[pivot])
            components = {tuple(sorted(other for other in reachable[node] if node in reachable[other])) for node in nodes}
            oracle = sorted(list(c) for c in components if len(c)>1 or (c[0],c[0]) in links)
            self.assertEqual(cycles(links),oracle)

    def test_deep_wait_chain_does_not_recurse_or_invent_cycle(self):
        chain = [(str(index), str(index+1)) for index in range(2100)]
        self.assertEqual(cycles(chain),[])
        ring = chain + [('2100','2097')]
        self.assertEqual(cycles(ring),[['2097','2098','2099','2100']])
