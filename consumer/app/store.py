"""Cassandra: reads the state, writes the result of an event in one logged batch."""
from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from cassandra import ConsistencyLevel, OperationTimedOut, RequestExecutionException
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable, Session
from cassandra.connection import ConnectionException
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy, TokenAwarePolicy
from cassandra.protocol import ErrorMessage
from cassandra.query import UNSET_VALUE, BatchStatement, BatchType

from . import metrics
from .config import Settings
from .domain import KEEP, Changes, Order, OrderLine, Snapshot, Stock, StockKey, order_of, products_of
from .errors import TransientError
from .events import Event

logger = logging.getLogger("consumer.cassandra")

# timeouts, unavailable replicas, broken connections: the request may succeed later
TRANSIENT_ERRORS = (NoHostAvailable, OperationTimedOut, RequestExecutionException, ConnectionException, ErrorMessage)

APPLIED = "APPLIED"
STALE = "STALE"


@dataclass(frozen=True)
class Position:
    partition: int
    offset: int


def _utc(value: datetime | None) -> datetime | None:
    """The driver returns naive UTC timestamps."""
    return value.replace(tzinfo=timezone.utc) if value is not None else None


def _set(value):
    """None -> do not touch the column (a null would be written as a tombstone)."""
    return UNSET_VALUE if value is None else value


class Store:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._cluster: Cluster | None = None
        self._session: Session | None = None

    # ------------------------------------------------------------------ connection
    def connect(self) -> None:
        settings = self._settings
        profile = ExecutionProfile(
            # any coordinator of the local DC that owns the data; a dead node is skipped
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=settings.cassandra_dc)),
            consistency_level=ConsistencyLevel.name_to_value[settings.read_consistency],
            request_timeout=settings.request_timeout,
        )
        cluster = Cluster(
            contact_points=settings.cassandra_hosts.split(","),
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            reconnection_policy=ExponentialReconnectionPolicy(1, 10),
            protocol_version=5,
            connect_timeout=10,
        )
        try:
            session = cluster.connect(settings.cassandra_keyspace)
            self._prepare(session)
        except Exception:
            cluster.shutdown()
            raise
        self._cluster, self._session = cluster, session

    def close(self) -> None:
        if self._cluster is not None:
            self._cluster.shutdown()
            self._session = None

    def ping(self) -> None:
        """Succeeds only if a quorum of replicas is alive, that is if the consumer can really work."""
        if self._session is None:
            raise RuntimeError("not connected yet")
        self._session.execute(self._select_processed, (UUID(int=0),), timeout=3)

    def _prepare(self, session: Session) -> None:
        self._write_cl = ConsistencyLevel.name_to_value[self._settings.write_consistency]
        prepare = session.prepare
        self._select_processed = prepare("SELECT event_id FROM processed_events WHERE event_id = ?")
        self._select_product = prepare(
            "SELECT zone_id, available_quantity, reserved_quantity, last_event_ts, last_event_id, last_reserved_delta "
            "FROM inventory_by_product WHERE product_id = ?"
        )
        self._select_order = prepare(
            "SELECT status, created_at, completed_at, last_event_ts, last_event_id, product_id, zone_id, quantity "
            "FROM orders_by_id WHERE order_id = ?"
        )
        self._insert_product_zone = prepare(
            "INSERT INTO inventory_by_product_zone (product_id, zone_id, available_quantity, reserved_quantity, "
            "last_event_ts, last_event_id, updated_at, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._insert_product = prepare(
            "INSERT INTO inventory_by_product (product_id, zone_id, available_quantity, reserved_quantity, "
            "last_event_ts, last_event_id, updated_at, supplier_id, last_reserved_delta, total_available, "
            "total_reserved) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._insert_zone = prepare(
            "INSERT INTO inventory_by_zone (product_id, zone_id, available_quantity, reserved_quantity, "
            "last_event_ts, last_event_id, updated_at, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._insert_order = prepare(
            "INSERT INTO orders_by_id (order_id, status, created_at, completed_at, last_event_ts, last_event_id, "
            "product_id, zone_id, quantity) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._insert_processed = prepare(
            "INSERT INTO processed_events (event_id, event_type, outcome, kafka_partition, kafka_offset, processed_at) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        self._insert_history = prepare(
            "INSERT INTO event_history_by_product (product_id, month, event_ts, event_id, event_type, schema_version, "
            "outcome, order_id, changes, supplier_id, kafka_partition, kafka_offset, processed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )

    # ------------------------------------------------------------------ reads
    def read(self, event: Event) -> tuple[bool, Snapshot]:
        """(already processed?, state the event needs). Queries run in parallel."""
        try:
            processed = self._session.execute_async(self._select_processed, (event.event_id,))
            products = products_of(event)
            futures = [(p, self._session.execute_async(self._select_product, (p,))) for p in products]
            order_id = order_of(event)
            order = self._read_order(order_id) if order_id is not None else None
            if processed.result().one() is not None:
                return True, Snapshot()
            if order is not None:
                missing = {line.product_id for line in order.lines} - set(products)
                futures += [(p, self._session.execute_async(self._select_product, (p,))) for p in sorted(missing)]
            stocks: dict[StockKey, Stock] = {}
            for product_id, future in futures:
                for row in future.result():
                    stocks[(product_id, row.zone_id)] = Stock(
                        available=row.available_quantity,
                        reserved=row.reserved_quantity,
                        last_event_ts=_utc(row.last_event_ts),
                        last_event_id=row.last_event_id,
                        last_reserved_delta=row.last_reserved_delta or 0,
                    )
            return False, Snapshot(stocks=stocks, order=order)
        except TRANSIENT_ERRORS as exc:
            metrics.CASSANDRA_READ_ERRORS.inc()
            raise TransientError(f"Cassandra read failed: {type(exc).__name__}: {exc}") from exc

    def _read_order(self, order_id: str) -> Order | None:
        rows = list(self._session.execute(self._select_order, (order_id,)))
        if not rows:
            return None
        head = rows[0]
        return Order(
            order_id=order_id,
            status=head.status,
            lines=tuple(OrderLine(r.product_id, r.zone_id, r.quantity) for r in rows),
            created_at=_utc(head.created_at),
            completed_at=_utc(head.completed_at),
            last_event_ts=_utc(head.last_event_ts),
            last_event_id=head.last_event_id,
        )

    # ------------------------------------------------------------------ writes
    def save(self, event: Event, snapshot: Snapshot, changes: Changes, position: Position) -> None:
        """All tables touched by the event, the order, the history and the mark "processed" in one LOGGED batch:
        either everything becomes visible or nothing. The mark cannot exist without the state and vice versa."""
        batch = self._batch()
        now = datetime.now(timezone.utc)
        for product_id in dict.fromkeys(product for product, _ in changes.stocks):
            self._add_product(batch, event, product_id, snapshot, changes, now, position)
        if changes.order is not None:
            order = changes.order
            for line in order.lines:
                batch.add(self._insert_order, (
                    order.order_id, order.status, order.created_at, _set(order.completed_at), order.last_event_ts,
                    order.last_event_id, line.product_id, line.zone_id, line.quantity,
                ))
        self._add_processed(batch, event, APPLIED, position, now)
        self._write(batch)

    def save_stale(self, event: Event, position: Position) -> None:
        """The state does not change, the event is remembered: a duplicate of it is skipped without a comparison."""
        batch = self._batch()
        now = datetime.now(timezone.utc)
        for product_id in products_of(event):
            self._add_history(batch, event, product_id, STALE, None, now, position)
        self._add_processed(batch, event, STALE, position, now)
        self._write(batch)

    def _add_product(
        self, batch: BatchStatement, event: Event, product_id: str, snapshot: Snapshot, changes: Changes,
        now: datetime, position: Position,
    ) -> None:
        # totals are recomputed from all zones of the product: they cannot drift away from the rows
        zones = {z: s for (p, z), s in snapshot.stocks.items() if p == product_id}
        changed = {z: s for (p, z), s in changes.stocks.items() if p == product_id}
        zones.update(changed)
        total_available = sum(s.available for s in zones.values())
        total_reserved = sum(s.reserved for s in zones.values())
        for zone_id, stock in changed.items():
            supplier = UNSET_VALUE if stock.supplier_id is KEEP else stock.supplier_id
            row = (
                product_id, zone_id, stock.available, stock.reserved, _set(stock.last_event_ts), stock.last_event_id,
                now, supplier,
            )
            batch.add(self._insert_product_zone, row)
            batch.add(self._insert_product, (*row, stock.last_reserved_delta, total_available, total_reserved))
            batch.add(self._insert_zone, row)
        result = {z: {"available": s.available, "reserved": s.reserved} for z, s in sorted(changed.items())}
        self._add_history(batch, event, product_id, APPLIED, json.dumps(result), now, position)

    def _add_history(
        self, batch: BatchStatement, event: Event, product_id: str, outcome: str, changes: str | None, now: datetime,
        position: Position,
    ) -> None:
        batch.add(self._insert_history, (
            product_id, event.timestamp.astimezone(timezone.utc).strftime("%Y-%m"), event.timestamp, event.event_id,
            event.event_type, event.schema_version, outcome, _set(getattr(event, "order_id", None)), _set(changes),
            _set(getattr(event, "supplier_id", None)), position.partition, position.offset, now,
        ))

    def _add_processed(
        self, batch: BatchStatement, event: Event, outcome: str, position: Position, now: datetime
    ) -> None:
        batch.add(
            self._insert_processed,
            (event.event_id, event.event_type, outcome, position.partition, position.offset, now),
        )

    def _batch(self) -> BatchStatement:
        return BatchStatement(batch_type=BatchType.LOGGED, consistency_level=self._write_cl)

    def _write(self, batch: BatchStatement) -> None:
        """The batch holds absolute values, so repeating it after a timeout with an unknown outcome is safe."""
        attempts = self._settings.write_attempts
        for attempt in range(1, attempts + 1):
            try:
                self._session.execute(batch)
                return
            except TRANSIENT_ERRORS as exc:
                metrics.CASSANDRA_WRITE_ERRORS.inc()
                logger.warning("batch write failed (%d/%d): %s: %s", attempt, attempts, type(exc).__name__, exc)
                if attempt == attempts:
                    raise TransientError(f"Cassandra write failed: {type(exc).__name__}: {exc}") from exc
                time.sleep(0.2 * 2 ** (attempt - 1))
