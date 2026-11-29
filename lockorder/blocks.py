"""Local adapter for an external fixed-capacity block allocator.

The adapter owns a SQLite file separate from the lock-order catalog.  It models
a remote block service without any network: a fixed number of numbered slots,
each handed out under a strictly increasing *generation*.  Every allocation and
every physical reclaim mints a deterministic receipt bound to one
``(slot, generation)`` pair, so a receipt can never be reused against a later
generation of the same slot.

The adapter is the durable authority on whether a physical reclaim actually
happened.  Reclaim events are written in the adapter's own transaction before
the local catalog is touched, which makes the "external reclaim succeeded but
the helper process died before recording it locally" crash recoverable:
reopening both files and asking the adapter about the original receipt reveals
the truth.
"""
from pathlib import Path
import sqlite3

from .store import transaction
from .wire import Rejected, fingerprint, name


class BlockConnection(sqlite3.Connection):
    """A catalog connection that can own one external-block adapter.

    A plain ``sqlite3.Connection`` is a C type with neither ``__dict__`` nor
    weak-reference support, so the adapter binding lives on this subclass
    instead of an attribute or a process-global registry (whose id keys could
    collide when connections are recycled).
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # Guard the default: sqlite3 may route more than one __init__ through
        # the same connection object, and an attached adapter must survive.
        if not hasattr(self, 'block_adapter'):
            self.block_adapter = None


def attach_block_adapter(conn, path):
    """Bind a block adapter database to a lock-order catalog connection."""
    adapter = BlockAdapter(path)
    conn.block_adapter = adapter
    return adapter


def detach_block_adapter(conn):
    adapter = getattr(conn, 'block_adapter', None)
    if adapter is not None:
        adapter.close()
        conn.block_adapter = None
    return adapter


def adapter_for(conn):
    return getattr(conn, 'block_adapter', None)


BLOCK_SCHEMA = """
CREATE TABLE IF NOT EXISTS block_meta (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    capacity INTEGER NOT NULL CHECK (capacity > 0)
);
CREATE TABLE IF NOT EXISTS block_slots (
    slot INTEGER PRIMARY KEY CHECK (slot >= 0),
    generation INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('free', 'occupied')),
    owner_tx TEXT
);
CREATE TABLE IF NOT EXISTS block_allocations (
    slot INTEGER NOT NULL, generation INTEGER NOT NULL, tx TEXT NOT NULL,
    alloc_receipt TEXT NOT NULL, PRIMARY KEY (slot, generation)
);
CREATE TABLE IF NOT EXISTS reclaim_events (
    slot INTEGER NOT NULL, generation INTEGER NOT NULL,
    reclaim_receipt TEXT NOT NULL, physical INTEGER NOT NULL,
    PRIMARY KEY (slot, generation)
);
"""


class BlockProcessKilled(RuntimeError):
    """Raised after a physical reclaim was durably committed in the adapter.

    Simulates the helper process being terminated in the window after the
    external reclaim succeeded but before the local lock-order catalog records
    completion.  The adapter transaction has already committed when this is
    raised; the caller's local transaction is expected to roll back.
    """


def alloc_receipt(slot, generation, tx):
    return fingerprint(['block-alloc', slot, generation, tx])


def reclaim_receipt(slot, generation, tx):
    return fingerprint(['block-reclaim', slot, generation, tx])


class BlockAdapter:
    """Fixed-capacity slot allocator backed by its own SQLite file."""

    def __init__(self, path):
        resolved = Path(path).resolve()
        resolved.parent.mkdir(parents=True, exist_ok=True)
        self.path = resolved
        self.conn = sqlite3.connect(resolved, isolation_level=None, timeout=10)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute('PRAGMA foreign_keys = ON')
        self.conn.executescript(BLOCK_SCHEMA)
        self._kill_next_physical = False

    def close(self):
        self.conn.close()

    def arm_kill(self):
        """Make the next physical reclaim raise :class:`BlockProcessKilled`."""
        self._kill_next_physical = True

    def clear_kill(self):
        self._kill_next_physical = False

    def open(self, capacity):
        if type(capacity) is not int or not 0 < capacity < 2 ** 62:
            raise Rejected('bad_number', value=capacity)
        with transaction(self.conn, write=True):
            existing = self.conn.execute('SELECT capacity FROM block_meta WHERE singleton=1').fetchone()
            if existing is not None:
                if existing['capacity'] != capacity:
                    raise Rejected('block_capacity_conflict',
                                   configured=existing['capacity'], requested=capacity)
                return {'status': 'block_opened', 'capacity': capacity, 'reopened': True}
            self.conn.execute('INSERT INTO block_meta VALUES (1, ?)', (capacity,))
            self.conn.executemany('INSERT INTO block_slots(slot, generation, state, owner_tx) VALUES (?, 1, ?, NULL)',
                                  ((slot, 'free') for slot in range(capacity)))
        return {'status': 'block_opened', 'capacity': capacity, 'reopened': False}

    def capacity(self):
        row = self.conn.execute('SELECT capacity FROM block_meta WHERE singleton=1').fetchone()
        return None if row is None else row['capacity']

    def allocate(self, tx):
        """Allocate a free slot to ``tx`` under the slot's next generation."""
        name(tx)
        with transaction(self.conn, write=True):
            if self.capacity() is None:
                raise Rejected('block_adapter_not_opened')
            slot_row = self.conn.execute(
                "SELECT * FROM block_slots WHERE state='free' ORDER BY slot LIMIT 1").fetchone()
            if slot_row is None:
                return None
            slot, generation = slot_row['slot'], slot_row['generation']
            receipt = alloc_receipt(slot, generation, tx)
            self.conn.execute("UPDATE block_slots SET state='occupied', owner_tx=? WHERE slot=?", (tx, slot))
            self.conn.execute('INSERT INTO block_allocations VALUES (?, ?, ?, ?)',
                              (slot, generation, tx, receipt))
        return {'status': 'block_allocated', 'tx': tx, 'slot': slot,
                'generation': generation, 'alloc_receipt': receipt}

    def inspect(self, receipt):
        """Return the adapter-side truth about an allocation receipt.

        ``reclaimed`` is authoritative: it is true when a reclaim event for the
        original generation exists, or when the slot is free / already serving a
        later generation.  Returns ``None`` for a receipt the adapter never
        minted.
        """
        allocation = self.conn.execute(
            'SELECT * FROM block_allocations WHERE alloc_receipt=?', (receipt,)).fetchone()
        if allocation is None:
            return None
        slot, generation, tx = allocation['slot'], allocation['generation'], allocation['tx']
        slot_row = self.conn.execute('SELECT * FROM block_slots WHERE slot=?', (slot,)).fetchone()
        event = self.conn.execute('SELECT 1 FROM reclaim_events WHERE slot=? AND generation=?',
                                  (slot, generation)).fetchone()
        reclaimed = (event is not None or slot_row['state'] == 'free'
                     or slot_row['generation'] != generation)
        return {'alloc_receipt': receipt, 'tx': tx, 'slot': slot, 'generation': generation,
                'slot_state': slot_row['state'], 'slot_generation': slot_row['generation'],
                'slot_owner': slot_row['owner_tx'], 'reclaimed': reclaimed,
                'reclaim_receipt': reclaim_receipt(slot, generation, tx)}

    def reclaim(self, receipt):
        """Physically reclaim the generation named by an allocation receipt.

        Outcomes:

        * ``physical_reclaim`` – the slot was occupied by this generation and is
          freed now; the next allocation reuses the slot under a new generation;
        * ``already_reclaimed`` – an idempotent redelivery: a physical reclaim
          for this exact generation is already on record, nothing is touched;
        * ``stale_receipt`` – the slot has since been reused under a later
          generation: no physical action is taken and the new owner is not
          harmed;
        * ``unknown_receipt`` – the adapter never minted this receipt.
        """
        with transaction(self.conn, write=True):
            allocation = self.conn.execute(
                'SELECT * FROM block_allocations WHERE alloc_receipt=?', (receipt,)).fetchone()
            if allocation is None:
                return {'status': 'unknown_receipt', 'alloc_receipt': receipt, 'physical': 0}
            slot, generation, tx = allocation['slot'], allocation['generation'], allocation['tx']
            receipt_value = reclaim_receipt(slot, generation, tx)
            event = self.conn.execute('SELECT * FROM reclaim_events WHERE slot=? AND generation=?',
                                      (slot, generation)).fetchone()
            if event is not None:
                return {'status': 'already_reclaimed', 'slot': slot, 'generation': generation,
                        'alloc_receipt': receipt, 'reclaim_receipt': receipt_value, 'physical': 0}
            slot_row = self.conn.execute('SELECT * FROM block_slots WHERE slot=?', (slot,)).fetchone()
            if slot_row['state'] == 'free' or slot_row['generation'] != generation:
                # A later generation now owns the slot: never free it on old authority.
                return {'status': 'stale_receipt', 'slot': slot, 'generation': generation,
                        'alloc_receipt': receipt, 'reclaim_receipt': receipt_value,
                        'current_generation': slot_row['generation'], 'physical': 0}
            self.conn.execute('INSERT INTO reclaim_events VALUES (?, ?, ?, 1)',
                              (slot, generation, receipt_value))
            self.conn.execute(
                'UPDATE block_slots SET state=?, owner_tx=NULL, generation=? WHERE slot=?',
                ('free', generation + 1, slot))
            physical = True
        if physical and self._kill_next_physical:
            self._kill_next_physical = False
            raise BlockProcessKilled(
                f'block helper died after reclaiming slot {slot} generation {generation}')
        return {'status': 'physical_reclaim', 'slot': slot, 'generation': generation,
                'alloc_receipt': receipt, 'reclaim_receipt': receipt_value,
                'physical': 1 if physical else 0}
