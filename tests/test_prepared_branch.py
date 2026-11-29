"""Prepared branches against an independent decision store in a second SQLite file."""
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
import subprocess
import sys
import time
import unittest

from lockorder import decisions
from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect, initialize
from lockorder.wire import Rejected, fingerprint

from .support import LockCase

ROOT = Path(__file__).resolve().parents[1]

# A killable helper that drives the cross-store protocol out of process:
# prepare in the branch store, then (when signalled) record the decision in
# the decision store, then (when signalled) import it back into the branch.
HELPER = '''
import os
import sys
import time

from lockorder import decisions
from lockorder.service import submit
from lockorder.store import connect

branch_path, decision_path, flags, tx, owner, coordinator, term = sys.argv[1:8]
term = int(term)


def raise_flag(name, text):
    with open(os.path.join(flags, name), "w") as handle:
        handle.write(text)


def wait_flag(name):
    while not os.path.exists(os.path.join(flags, name)):
        time.sleep(0.02)


branch = connect(branch_path)
prepared = submit(branch, "helper-prepare", "prepare",
                  {"tx": tx, "owner": owner, "coordinator": coordinator, "term": term})
assert prepared["status"] == "branch_prepared", prepared
raise_flag("prepared", prepared["digest"])
wait_flag("decide")
store = connect(decision_path)
decisions.decide(store, coordinator, term, tx, prepared["digest"], commit=True)
raise_flag("decided", "commit")
wait_flag("import")
record = decisions.decision_for(store, tx, prepared["digest"], term)
settled = submit(branch, "helper-import", "import", {"tx": tx, "decision": record})
assert settled["status"] == "branch_committed", settled
raise_flag("imported", "done")
'''


class BranchCase(LockCase):
    """A branch store (self.conn) plus an independent decision store."""

    def setUp(self):
        super().setUp()
        self.decision_path = self.temp / 'decisions.sqlite'
        self.decision_store = self.enterContext(closing(connect(self.decision_path)))
        decisions.initialize(self.decision_store)

    def prepare(self, tx, coordinator='coord', term=1):
        return self.call('prepare', tx=tx, owner=tx, coordinator=coordinator, term=term)

    def decided(self, tx, digest, term=1):
        return decisions.decision_for(self.decision_store, tx, digest, term)

    def bill_prepared(self):
        self.call('resource', resource='billing', value='invoice:open')
        self.start('bill', 3)
        self.req('bill', 'billing')
        self.call('write', tx='bill', owner='bill', resource='billing', value='invoice:paid')
        decisions.register(self.decision_store, 'coord', 1)
        return self.prepare('bill')['digest']


class PrepareProtection(BranchCase):
    def test_prepared_branch_keeps_locks_and_intents_and_blocks_client_finish(self):
        digest = self.bill_prepared()
        self.assertEqual(digest, fingerprint([['billing', 'invoice:paid']]))
        # Everything is retained: the X lock, the staged intent, the branch itself.
        self.assertEqual(self.rows('SELECT tx, mode FROM held_locks'), [('bill', 'X')])
        self.assertEqual(self.rows('SELECT tx, state FROM write_intents'), [('bill', 'staged')])
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('prepared',)])
        # The ordinary client finish can neither publish nor roll back now.
        self.assertEqual(self.call('finish', tx='bill', owner='bill', commit=True)['status'],
                         'branch_awaits_decision')
        self.assertEqual(self.call('finish', tx='bill', owner='bill', commit=False)['status'],
                         'branch_awaits_decision')
        self.assertEqual(self.call('finish', tx='bill', owner='intruder', commit=True)['status'],
                         'transaction_not_owned')
        # The branch is frozen: no new writes, locks or repeated prepares.
        self.assertEqual(self.call('write', tx='bill', owner='bill', resource='billing',
                                   value='invoice:swapped')['status'], 'transaction_terminal')
        self.assertEqual(self.req('bill', 'billing', 'S', 'BILL-S')['status'], 'transaction_terminal')
        self.assertEqual(self.prepare('bill')['status'], 'branch_already_prepared')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('invoice:open', 0)])
        self.audited()

    def deadlock_with_prepared(self):
        self.call('resource', resource='r1', value='v1')
        self.call('resource', resource='r2', value='v2')
        self.start('p', 0)
        self.start('q', 5)
        self.req('p', 'r1')
        self.req('q', 'r2')
        self.req('p', 'r2')
        self.req('q', 'r1')
        captured = self.call('scan', scan='g')
        self.assertEqual(captured['cycles'], [['p', 'q']])
        decisions.register(self.decision_store, 'coord', 1)
        self.prepare('p')

    def test_scan_sees_prepared_blocking_but_resolver_cannot_sacrifice_it(self):
        self.deadlock_with_prepared()
        # The prepare changed no edge: the frozen scan still matches the live graph.
        self.scope('lead', 'p')
        self.scope('lead', 'q')
        resolved = self.resolve('r-one', 'g', 'p')
        self.assertEqual(resolved['status'], 'victim_aborted')
        # p is the least important and would be the natural victim; prepared, it is immune.
        self.assertEqual(resolved['victim'], 'q')
        self.assertEqual(resolved['protected'], ['p'])
        self.assertEqual([grant['tx'] for grant in resolved['regranted']], ['p'])
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='p'"), [('prepared',)])
        self.audited()

    def test_prepared_branch_is_not_a_victim_even_when_only_it_is_authorized(self):
        self.deadlock_with_prepared()
        self.scope('lead', 'p')
        resolved = self.resolve('r-two', 'g', 'p')
        self.assertEqual(resolved['status'], 'no_authorized_victim')
        self.assertEqual(resolved['protected'], ['p'])
        # Both survive; a fresh scan still shows the prepared branch blocking q.
        fresh = self.call('scan', scan='h')
        self.assertEqual(fresh['cycles'], [['p', 'q']])
        self.assertEqual({(edge['waiter'], edge['blocker']) for edge in fresh['edges']},
                         {('p', 'q'), ('q', 'p')})
        self.assertEqual(self.rows('SELECT tx, state FROM transactions ORDER BY tx'),
                         [('p', 'prepared'), ('q', 'active')])
        self.audited()

    def test_ordinary_transactions_are_not_dragged_into_the_protocol(self):
        self.call('resource', resource='ledger', value='page:0')
        self.bill_prepared()
        # A transaction that never prepared settles exactly as before.
        self.start('plain', 1)
        self.req('plain', 'ledger')
        self.call('write', tx='plain', owner='plain', resource='ledger', value='page:1')
        finished = self.call('finish', tx='plain', owner='plain', commit=True)
        self.assertEqual(finished['status'], 'transaction_committed')
        self.assertEqual(finished['published'], [dict(resource='ledger', version=1, value='page:1')])
        # And a plain abort still discards without any decision record.
        self.start('temp', 0)
        self.req('temp', 'ledger')
        self.call('write', tx='temp', owner='temp', resource='ledger', value='page:2')
        self.assertEqual(self.call('finish', tx='temp', owner='temp', commit=False)['status'],
                         'transaction_aborted')
        self.assertEqual(self.rows("SELECT value, version FROM resources WHERE resource='ledger'"),
                         [('page:1', 1)])
        self.audited()


class TwoFileRecovery(unittest.TestCase):
    """Kill the helper between the two stores, reopen both, and recover."""

    def setUp(self):
        self.temp = Path(self.enterContext(TemporaryDirectory()))
        self.branch_path = self.temp / 'branch.sqlite'
        self.decision_path = self.temp / 'decisions.sqlite'
        self.flags = self.temp / 'flags'
        self.flags.mkdir()
        self.calls = 0
        self.helper_calls = 0
        self.helper_proc = None

    def tearDown(self):
        if self.helper_proc is not None and self.helper_proc.poll() is None:
            self.helper_proc.kill()
        if self.helper_proc is not None:
            self.helper_proc.communicate(timeout=10)

    def open_branch(self):
        conn = connect(self.branch_path)
        initialize(conn)
        return conn

    def open_decisions(self):
        conn = connect(self.decision_path)
        decisions.initialize(conn)
        return conn

    def call(self, conn, operation, **args):
        self.calls += 1
        return submit(conn, f'crash-{self.calls}', operation, args)

    def seed(self):
        with closing(self.open_branch()) as branch, closing(self.open_decisions()) as store:
            self.call(branch, 'resource', resource='billing', value='invoice:open')
            self.call(branch, 'begin', tx='bill', owner='bill', team='finance', importance=3)
            self.call(branch, 'acquire', tx='bill', owner='bill', resource='billing',
                      mode='X', ticket='BILL-X')
            self.call(branch, 'write', tx='bill', owner='bill', resource='billing',
                      value='invoice:paid')
            self.call(branch, 'begin', tx='waiter', owner='waiter', team='logistics', importance=1)
            waiting = self.call(branch, 'acquire', tx='waiter', owner='waiter', resource='billing',
                                mode='X', ticket='WAIT-X')
            self.assertEqual(waiting['status'], 'lock_waiting')
            self.assertEqual(waiting['blockers'], [dict(tx='bill', basis='held')])
            decisions.register(store, 'coord', 1)

    def launch_helper(self):
        self.helper_proc = subprocess.Popen(
            [sys.executable, '-B', '-c', HELPER, str(self.branch_path), str(self.decision_path),
             str(self.flags), 'bill', 'bill', 'coord', '1'],
            cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def wait_flag(self, name, timeout=15):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            flag = self.flags / name
            if flag.exists():
                return flag.read_text()
            if self.helper_proc.poll() is not None:
                _, stderr = self.helper_proc.communicate()
                raise AssertionError(f'helper exited before {name}: {stderr}')
            time.sleep(0.02)
        raise AssertionError(f'timed out waiting for flag {name}')

    def kill_helper(self):
        self.helper_proc.kill()
        self.helper_proc.communicate(timeout=10)

    def audited(self, expected):
        with closing(connect(self.branch_path, readonly=True)) as check:
            report = audit(check)
        self.assertTrue(report['verified'], report)
        self.assertEqual(report['replayed_commands'], expected)

    def test_helper_runs_prepare_decide_import_to_completion(self):
        self.seed()
        self.launch_helper()
        self.wait_flag('prepared')
        (self.flags / 'decide').touch()
        self.wait_flag('decided')
        (self.flags / 'import').touch()
        self.wait_flag('imported')
        self.helper_proc.communicate(timeout=10)
        self.assertEqual(self.helper_proc.returncode, 0)
        self.helper_calls = 2
        with closing(self.open_branch()) as branch:
            state = branch.execute("SELECT state FROM transactions WHERE tx='bill'").fetchone()[0]
            self.assertEqual(state, 'committed')
            self.assertEqual(branch.execute("SELECT value, version FROM resources "
                                            "WHERE resource='billing'").fetchone()[:],
                             ('invoice:paid', 1))
            self.assertEqual(branch.execute("SELECT tx FROM held_locks "
                                            "WHERE resource='billing'").fetchone()[0], 'waiter')
            self.call(branch, 'write', tx='waiter', owner='waiter', resource='billing',
                      value='invoice:closed')
            self.call(branch, 'finish', tx='waiter', owner='waiter', commit=True)
        self.audited(self.calls + self.helper_calls)

    def test_kill_between_prepare_and_decision_recovers_only_via_close_grant(self):
        self.seed()
        self.launch_helper()
        digest = self.wait_flag('prepared')
        self.kill_helper()
        self.helper_calls = 1  # only the prepare reached the branch journal
        with closing(self.open_branch()) as branch, closing(self.open_decisions()) as store:
            # The prepare is durable across the crash; no decision exists anywhere.
            self.assertEqual([row['tx'] for row in branch.execute('SELECT tx FROM prepared_branches')],
                             ['bill'])
            self.assertEqual(branch.execute("SELECT digest FROM prepared_branches "
                                            "WHERE tx='bill'").fetchone()[0], digest)
            self.assertEqual(branch.execute("SELECT state FROM transactions "
                                            "WHERE tx='bill'").fetchone()[0], 'prepared')
            self.assertEqual(decisions.all_decisions(store), [])
            # Lost contact is not a rollback: recovery over an empty decision store changes nothing.
            recovered = self.call(branch, 'recover', decisions=[])
            self.assertEqual(recovered['settled'], [])
            self.assertEqual([entry['tx'] for entry in recovered['waiting']], ['bill'])
            # The old client can neither publish nor roll back behind the coordinator's back.
            self.assertEqual(self.call(branch, 'finish', tx='bill', owner='bill',
                                       commit=True)['status'], 'branch_awaits_decision')
            self.assertEqual(self.call(branch, 'finish', tx='bill', owner='bill',
                                       commit=False)['status'], 'branch_awaits_decision')
            # The branch still blocks the waiter and keeps its intent.
            self.assertEqual(branch.execute("SELECT state FROM lock_requests "
                                            "WHERE ticket='WAIT-X'").fetchone()[0], 'waiting')
            self.assertEqual(branch.execute("SELECT state FROM write_intents "
                                            "WHERE tx='bill'").fetchone()[0], 'staged')
            # A close without the persisted grant is refused.
            with self.assertRaises(Rejected) as denied:
                decisions.close(store, 'closer', 'bill', digest, 1)
            self.assertEqual(denied.exception.result['status'], 'close_not_authorized')
            # With the grant persisted, the authorized closer ends the uncertainty.
            decisions.grant_close(store, 'closer')
            self.assertEqual(decisions.close(store, 'closer', 'bill', digest, 1)['status'],
                             'close_recorded')
            record = decisions.decision_for(store, 'bill', digest, 1)
            settled = self.call(branch, 'recover', decisions=[record])
            self.assertEqual([entry['decision'] for entry in settled['settled']], ['abort'])
            self.assertEqual([grant['tx'] for grant in settled['settled'][0]['regranted']], ['waiter'])
            # The prepared value was never published; the waiter writes the only revision.
            self.assertEqual(branch.execute("SELECT value, version FROM resources "
                                            "WHERE resource='billing'").fetchone()[:],
                             ('invoice:open', 0))
            self.call(branch, 'write', tx='waiter', owner='waiter', resource='billing',
                      value='invoice:escalated')
            published = self.call(branch, 'finish', tx='waiter', owner='waiter',
                                  commit=True)['published']
            self.assertEqual(published, [dict(resource='billing', version=1, value='invoice:escalated')])
            self.assertEqual(branch.execute('SELECT count(*) FROM committed_writes').fetchone()[0], 1)
        self.audited(self.calls + self.helper_calls)

    def test_kill_between_decision_and_import_recovers_commit_exactly_once(self):
        self.seed()
        self.launch_helper()
        self.wait_flag('prepared')
        (self.flags / 'decide').touch()
        self.wait_flag('decided')
        self.kill_helper()
        self.helper_calls = 1  # the import never reached the branch journal
        with closing(self.open_branch()) as branch, closing(self.open_decisions()) as store:
            records = decisions.all_decisions(store)
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0]['outcome'], 'commit')
            # The durable decision alone moves nothing in the branch store.
            self.assertEqual(branch.execute("SELECT state FROM transactions "
                                            "WHERE tx='bill'").fetchone()[0], 'prepared')
            self.assertEqual(branch.execute("SELECT state FROM lock_requests "
                                            "WHERE ticket='WAIT-X'").fetchone()[0], 'waiting')
            settled = self.call(branch, 'recover', decisions=records)
            self.assertEqual(settled['settled'][0]['published'],
                             [dict(resource='billing', version=1, value='invoice:paid')])
            self.assertEqual([grant['tx'] for grant in settled['settled'][0]['regranted']], ['waiter'])
            # Exactly once: repeated recovery and a direct re-import publish nothing more.
            self.assertEqual(self.call(branch, 'recover', decisions=records)['settled'], [])
            again = self.call(branch, 'import', tx='bill', decision=records[0])
            self.assertEqual(again['status'], 'decision_already_imported')
            self.assertEqual(branch.execute('SELECT count(*) FROM committed_writes').fetchone()[0], 1)
            # The waiter receives the lock only now and appends its own revision.
            self.assertEqual(branch.execute("SELECT tx FROM held_locks "
                                            "WHERE resource='billing'").fetchone()[0], 'waiter')
            self.call(branch, 'write', tx='waiter', owner='waiter', resource='billing',
                      value='invoice:reconciled')
            published = self.call(branch, 'finish', tx='waiter', owner='waiter',
                                  commit=True)['published']
            self.assertEqual(published, [dict(resource='billing', version=2, value='invoice:reconciled')])
        self.audited(self.calls + self.helper_calls)


class SettlementHandoff(BranchCase):
    def test_commit_decision_publishes_once_then_hands_lock_to_waiter(self):
        digest = self.bill_prepared()
        self.start('waiter', 1)
        waiting = self.req('waiter', 'billing')
        self.assertEqual(waiting['status'], 'lock_waiting')
        # No decision yet: the branch waits, the client cannot finish, the waiter is not served.
        recovered = self.call('recover', decisions=[])
        self.assertEqual([entry['tx'] for entry in recovered['waiting']], ['bill'])
        self.assertEqual(self.call('finish', tx='bill', owner='bill', commit=True)['status'],
                         'branch_awaits_decision')
        # The global decision lands in the other store; the branch store is untouched until import.
        decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=True)
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('prepared',)])
        self.assertEqual(self.rows("SELECT state FROM lock_requests WHERE tx='waiter'"), [('waiting',)])
        record = self.decided('bill', digest)
        settled = self.call('import', tx='bill', decision=record)
        self.assertEqual(settled['status'], 'branch_committed')
        self.assertEqual(settled['published'], [dict(resource='billing', version=1, value='invoice:paid')])
        self.assertEqual([grant['tx'] for grant in settled['regranted']], ['waiter'])
        # Only after the real settlement does the waiter hold the lock.
        self.assertEqual(self.rows("SELECT tx, mode FROM held_locks WHERE resource='billing'"),
                         [('waiter', 'X')])
        # Publish exactly once, however the decision is offered again.
        again = self.call('import', tx='bill', decision=record)
        self.assertEqual(again['status'], 'decision_already_imported')
        self.assertEqual(self.call('recover', decisions=[record])['settled'], [])
        self.assertEqual(self.rows('SELECT resource, revision FROM committed_writes'), [('billing', 1)])
        # The waiter finishes the handoff chain with the next revision.
        self.call('write', tx='waiter', owner='waiter', resource='billing', value='invoice:reconciled')
        final = self.call('finish', tx='waiter', owner='waiter', commit=True)
        self.assertEqual(final['published'], [dict(resource='billing', version=2, value='invoice:reconciled')])
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('committed',)])
        self.audited()

    def test_missing_decision_and_explicit_rollback_are_distinct(self):
        self.call('resource', resource='ledger', value='page:0')
        digest = self.bill_prepared()
        self.start('note', 2)
        self.req('note', 'ledger')
        self.call('write', tx='note', owner='note', resource='ledger', value='page:1')
        note_digest = self.prepare('note')['digest']
        # Only note gets a decision: an explicit rollback. bill gets silence.
        decisions.decide(self.decision_store, 'coord', 1, 'note', note_digest, commit=False)
        record = self.decided('note', note_digest)
        recovered = self.call('recover', decisions=[record])
        self.assertEqual([entry['tx'] for entry in recovered['settled']], ['note'])
        self.assertEqual(recovered['settled'][0]['decision'], 'abort')
        self.assertEqual([entry['tx'] for entry in recovered['waiting']], ['bill'])
        # The undecided branch keeps everything; the rolled-back one released everything.
        self.assertEqual(self.rows('SELECT tx, state FROM write_intents ORDER BY tx'),
                         [('bill', 'staged'), ('note', 'discarded')])
        self.assertEqual(self.rows('SELECT tx FROM held_locks'), [('bill',)])
        self.assertEqual(self.rows('SELECT resource, version FROM resources ORDER BY resource'),
                         [('billing', 0), ('ledger', 0)])
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='note'"), [('aborted',)])
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('prepared',)])
        self.audited()


class DecisionIntegrity(BranchCase):
    def test_same_prepare_rejects_conflicting_outcomes(self):
        digest = self.bill_prepared()
        with self.assertRaises(Rejected) as unknown:
            decisions.decide(self.decision_store, 'stranger', 1, 'bill', digest, commit=True)
        self.assertEqual(unknown.exception.result['status'], 'unknown_coordinator')
        first = decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=True)
        self.assertEqual(first['status'], 'decision_recorded')
        retry = decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=True)
        self.assertEqual(retry['status'], 'decision_already_recorded')
        # The same prepare can never receive the opposite terminal state.
        with self.assertRaises(Rejected) as conflict:
            decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=False)
        self.assertEqual(conflict.exception.result['status'], 'decision_conflict')
        # A close grant does not let a closer contradict the recorded commit either.
        decisions.grant_close(self.decision_store, 'closer')
        with self.assertRaises(Rejected) as close_conflict:
            decisions.close(self.decision_store, 'closer', 'bill', digest, 1)
        self.assertEqual(close_conflict.exception.result['status'], 'decision_conflict')
        record = self.decided('bill', digest)
        self.assertEqual(self.call('import', tx='bill', decision=record)['status'], 'branch_committed')
        # Once settled, a contradictory record is refused and nothing is republished.
        forged = dict(record, outcome='abort')
        self.assertEqual(self.call('import', tx='bill', decision=forged)['status'],
                         'branch_decision_conflict')
        self.assertEqual(self.rows('SELECT resource, revision FROM committed_writes'), [('billing', 1)])
        self.audited()

    def test_stale_term_is_rejected_at_issue_and_at_import(self):
        digest = self.bill_prepared()
        # The coordinator moves to a new term; the old one can no longer issue.
        decisions.register(self.decision_store, 'coord', 2)
        with self.assertRaises(Rejected) as stale:
            decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=True)
        self.assertEqual(stale.exception.result['status'], 'stale_term')
        with self.assertRaises(Rejected) as stale_register:
            decisions.register(self.decision_store, 'coord', 1)
        self.assertEqual(stale_register.exception.result['status'], 'stale_term')
        with self.assertRaises(Rejected) as future:
            decisions.decide(self.decision_store, 'coord', 3, 'bill', digest, commit=True)
        self.assertEqual(future.exception.result['status'], 'unregistered_term')
        # A decision under the new term records, but it is not bound to the term-1 prepare.
        late = decisions.decide(self.decision_store, 'coord', 2, 'bill', digest, commit=True)
        self.assertEqual(late['status'], 'decision_recorded')
        record = self.decided('bill', digest, term=2)
        self.assertEqual(self.call('import', tx='bill', decision=record)['status'],
                         'decision_term_mismatch')
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('prepared',)])
        # The term-1 prepare can still be closed under its own term; the late term-2
        # decision cannot change that outcome.
        decisions.grant_close(self.decision_store, 'closer')
        decisions.close(self.decision_store, 'closer', 'bill', digest, 1)
        settled = self.call('import', tx='bill', decision=self.decided('bill', digest, term=1))
        self.assertEqual(settled['status'], 'branch_aborted')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('invoice:open', 0)])
        self.audited()

    def test_close_requires_persisted_grant_and_cannot_be_contradicted(self):
        digest = self.bill_prepared()
        with self.assertRaises(Rejected) as denied:
            decisions.close(self.decision_store, 'closer', 'bill', digest, 1)
        self.assertEqual(denied.exception.result['status'], 'close_not_authorized')
        decisions.grant_close(self.decision_store, 'closer')
        decisions.grant_close(self.decision_store, 'closer', enabled=False)
        with self.assertRaises(Rejected) as revoked:
            decisions.close(self.decision_store, 'closer', 'bill', digest, 1)
        self.assertEqual(revoked.exception.result['status'], 'close_not_authorized')
        decisions.grant_close(self.decision_store, 'closer')
        self.assertEqual(decisions.close(self.decision_store, 'closer', 'bill', digest, 1)['outcome'],
                         'abort')
        again = decisions.close(self.decision_store, 'closer', 'bill', digest, 1)
        self.assertEqual(again['status'], 'close_already_recorded')
        # A recorded close wins the race: the coordinator cannot contradict it.
        with self.assertRaises(Rejected) as conflict:
            decisions.decide(self.decision_store, 'coord', 1, 'bill', digest, commit=True)
        self.assertEqual(conflict.exception.result['status'], 'decision_conflict')
        record = self.decided('bill', digest)
        self.assertEqual(record['kind'], 'close')
        settled = self.call('import', tx='bill', decision=record)
        self.assertEqual(settled['status'], 'branch_aborted')
        self.assertEqual(self.rows('SELECT state FROM write_intents'), [('discarded',)])
        self.audited()

    def test_import_requires_the_record_bound_to_the_prepare(self):
        digest = self.bill_prepared()
        # A decision for content the branch never prepared does not bind.
        swapped = fingerprint([['billing', 'invoice:swapped']])
        decisions.decide(self.decision_store, 'coord', 1, 'bill', swapped, commit=True)
        foreign = self.decided('bill', swapped)
        self.assertEqual(self.call('import', tx='bill', decision=foreign)['status'],
                         'decision_not_bound')
        # Nor does a decision issued under another coordinator's identity.
        impostor = {'tx': 'bill', 'digest': digest, 'term': 1, 'outcome': 'commit',
                    'issuer': 'impostor', 'kind': 'decision'}
        self.assertEqual(self.call('import', tx='bill', decision=impostor)['status'],
                         'decision_not_bound')
        # Import for a transaction that never prepared is refused as well.
        self.start('plain', 1)
        record = {'tx': 'plain', 'digest': digest, 'term': 1, 'outcome': 'commit',
                  'issuer': 'coord', 'kind': 'decision'}
        self.assertEqual(self.call('import', tx='plain', decision=record)['status'],
                         'branch_not_prepared')
        # The branch is untouched by all of it.
        self.assertEqual(self.rows("SELECT state FROM transactions WHERE tx='bill'"), [('prepared',)])
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('invoice:open', 0)])
        self.audited()
