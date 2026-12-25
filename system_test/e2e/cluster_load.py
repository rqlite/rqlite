#!/usr/bin/env python

import json
import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from helpers import Cluster, Node, TIMEOUT

RQLITED_PATH = os.environ['RQLITED_PATH']
CLIENTS = 10
REQUESTS_PER_CLIENT = 1500
ROWS_PER_TABLE = CLIENTS * REQUESTS_PER_CLIENT

SCHEMA = [
  """CREATE TABLE orders (
       order_id INTEGER PRIMARY KEY,
       client_id INTEGER NOT NULL,
       order_no INTEGER NOT NULL,
       created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
       tracking_id INTEGER NOT NULL DEFAULT (random()),
       UNIQUE (client_id, order_no)
     )""",
  """CREATE TABLE receipts (
       order_id INTEGER PRIMARY KEY REFERENCES orders(order_id),
       amount_cents INTEGER NOT NULL CHECK (amount_cents > 0),
       issued_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%d %H:%M:%f', 'now')),
       token TEXT NOT NULL DEFAULT (hex(randomblob(16))) UNIQUE
     )""",
  """CREATE TABLE items (
       order_id INTEGER PRIMARY KEY REFERENCES orders(order_id),
       sku TEXT NOT NULL,
       quantity INTEGER NOT NULL CHECK (quantity > 0),
       unit_cents INTEGER NOT NULL CHECK (unit_cents > 0),
       total_cents INTEGER GENERATED ALWAYS AS (quantity * unit_cents) STORED
     )""",
]

class TestClusterLoad(unittest.TestCase):
  def setUp(self):
    self.cluster = Cluster([
      Node(RQLITED_PATH, str(i), raft_snap_threshold=10, raft_snap_int="1s")
      for i in range(3)
    ])
    self.addCleanup(self.cluster.deprovision)
    first = self.cluster.nodes[0]
    first.start()
    first.wait_for_leader()
    for node in self.cluster.nodes[1:]:
      node.start(join=first.RaftAddr())
      node.wait_for_leader()
    self.assertEqual(len(first.nodes()), 3)

  def test_concurrent_writes(self):
    """Verify unique tracking IDs, then check that the restarted cluster and a new node retain every row."""
    result = self.cluster.wait_for_leader().execute_raw(json.dumps(SCHEMA))
    self.assertEqual(result, {'results': [{}] * len(SCHEMA)})

    tables = ('orders', 'receipts', 'items')
    print(f'Inserting {ROWS_PER_TABLE * len(tables):,} rows total ({ROWS_PER_TABLE:,} per table) '
          f'with {CLIENTS} clients sending {REQUESTS_PER_CLIENT:,} requests each', flush=True)
    start = threading.Barrier(CLIENTS, timeout=TIMEOUT)
    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
      clients = [pool.submit(self.write_orders, client_id, start) for client_id in range(CLIENTS)]
      for client in clients:
        client.result()

    # Local reads can lag behind a successful write until the followers apply it.
    leader = self.cluster.wait_for_leader()
    index = leader.fsm_index()
    for node in self.cluster.nodes:
      node.wait_for_fsm_index(index)

    # Keep the original rows so even identical data loss on all nodes is detected.
    expected = {table: self.read_table(leader, table) for table in tables}
    result = leader.query('SELECT COUNT(DISTINCT tracking_id) FROM orders', level='none')['results'][0]
    self.assertNotIn('error', result)
    self.assertEqual(result['values'], [[ROWS_PER_TABLE]], 'Duplicate tracking IDs')
    print(f'Verified {ROWS_PER_TABLE:,} unique tracking IDs on the leader.', flush=True)

    for node in self.cluster.nodes:
      if node != leader:
        self.assert_tables(node, expected)

    print('All rows match. Restarting the entire cluster.', flush=True)
    self.cluster.stop()
    self.cluster.start()

    leader = self.cluster.wait_for_leader()
    members = {node.node_id for node in self.cluster.nodes}
    for node in self.cluster.nodes:
      self.assertEqual(node.wait_for_leader()['node_id'], leader.node_id)
      self.assertEqual(set(node.nodes()), members)
      node.wait_for_fsm_index(index)

    print(f'Cluster reformed with leader {leader.node_id}. Checking pre-restart rows.', flush=True)
    for node in self.cluster.nodes:
      self.assert_tables(node, expected)

    print('Joining a fourth node and checking its local data.', flush=True)
    fourth = Node(RQLITED_PATH, '3', raft_snap_threshold=10, raft_snap_int="1s")
    self.cluster.nodes.append(fourth)
    fourth.start(join=leader.RaftAddr())
    fourth.wait_for_fsm_index(index)
    self.assertEqual(fourth.wait_for_leader()['node_id'], leader.node_id)
    self.assertEqual(set(leader.nodes()), members | {fourth.node_id})
    self.assert_tables(fourth, expected)

  def assert_tables(self, node, expected):
    for table, rows in expected.items():
      self.assertEqual(self.read_table(node, table), rows, f'{table} on node {node.node_id}')

  def write_orders(self, client_id, start):
    # Send writes to followers as well as the leader to exercise forwarding.
    node = self.cluster.nodes[client_id % len(self.cluster.nodes)]
    start.wait()
    for order_no in range(1, REQUESTS_PER_CLIENT + 1):
      order_id = client_id * REQUESTS_PER_CLIENT + order_no
      unit_cents = 100 + client_id
      statements = [
        ['INSERT INTO orders(order_id, client_id, order_no) VALUES (?, ?, ?)',
         order_id, client_id, order_no],
        ['INSERT INTO receipts(order_id, amount_cents) VALUES (?, ?)',
         order_id, order_no * unit_cents],
        ['INSERT INTO items(order_id, sku, quantity, unit_cents) VALUES (?, ?, ?, ?)',
         order_id, f'SKU-{client_id}', order_no, unit_cents],
      ]
      result = node.execute_raw(json.dumps(statements))
      expected = {'last_insert_id': order_id, 'rows_affected': 1}
      self.assertEqual(result, {'results': [expected] * len(statements)},
                       f'client {client_id}, order {order_id}, node {node.node_id}')

  def read_table(self, node, table):
    result = node.query(f'SELECT * FROM {table} ORDER BY order_id', level='none')['results'][0]
    context = f'{table} on node {node.node_id}'
    self.assertNotIn('error', result, context)
    rows = result.get('values', [])
    print(f'Read {len(rows):,} rows from {context}', flush=True)
    self.assertEqual(len(rows), ROWS_PER_TABLE, context)
    return rows

if __name__ == "__main__":
  unittest.main(verbosity=2)
