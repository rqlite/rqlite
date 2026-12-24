#!/usr/bin/env python3
"""Requires the OpenTelemetry Collector configured by end_to_end_otlp in .circleci/config.yml."""

import os
import re
import time
import unittest

import requests

from helpers import Node, TIMEOUT, deprovision_node, random_string

RQLITED_PATH = os.environ['RQLITED_PATH']
METRICS_URL = 'http://127.0.0.1:8889/metrics'
QUERIES = 'rqlite_http_queries_total'
GOROUTINES = 'go_goroutine_count'


class TestOTLP(unittest.TestCase):
  def setUp(self):
    # A Collector reused across runs can still expose earlier nodes' metrics.
    self.node = Node(RQLITED_PATH, 'otlp-' + random_string(10),
                     otlp_endpoint='127.0.0.1:4317', otlp_insecure=True,
                     otlp_metrics_interval='1s')
    self.addCleanup(self.node.stdout_fd.close)
    self.addCleanup(self.node.stderr_fd.close)
    self.addCleanup(deprovision_node, self.node)
    self.node.start()
    self.node.wait_for_leader()

  def test_metrics(self):
    """The Collector receives Go runtime metrics and counts each HTTP query exactly once."""
    # Internal database queries do not pass through the HTTP query handler.
    baseline = self.wait_for_metrics()
    for _ in range(5):
      self.assertEqual(self.node.query('SELECT 1')['results'][0]['values'], [[1]])
    self.wait_for_metrics(expected_queries=baseline + 5)

    status = self.node.status()['otlp_metrics']
    self.assertGreater(status['exports'], 0, status)
    self.assertEqual(status['export_errors'], 0, status)

  def wait_for_metrics(self, expected_queries=None):
    """Wait for both metrics from this node and return its HTTP query count."""
    deadline = time.monotonic() + TIMEOUT
    counter_type = f'# TYPE {QUERIES} counter'
    while time.monotonic() < deadline:
      try:
        response = requests.get(METRICS_URL, timeout=2)
        response.raise_for_status()
      except requests.RequestException as e:
        last = str(e)
      else:
        last = [line for line in response.text.splitlines()
                if line.startswith((QUERIES + '{', GOROUTINES + '{', '# TYPE ' + QUERIES + ' '))]
        queries = self.metric_value(last, QUERIES)
        goroutines = self.metric_value(last, GOROUTINES) or 0
        if counter_type in last and queries is not None and goroutines > 0:
          if expected_queries is None or queries == expected_queries:
            return queries
      time.sleep(0.2)

    expected = 'a query counter' if expected_queries is None else f'{expected_queries} queries'
    self.fail(f'Expected {expected} and a positive goroutine count for {self.node.node_id}. '
              f'Collector returned {last}, '
              f'otlp_metrics={self.node.status().get("otlp_metrics")}')

  def metric_value(self, lines, name):
    """Return this node's sample from the Prometheus output, regardless of label order."""
    for line in lines:
      if line.startswith(name + '{'):
        labels, value = line.rsplit(None, 1)
        labels = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        if labels.get('job') == 'rqlite' and labels.get('instance') == self.node.node_id:
          return float(value)
    return None


if __name__ == '__main__':
  unittest.main()
