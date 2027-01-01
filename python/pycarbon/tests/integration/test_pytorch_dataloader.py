# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


"""Unit tests for the PyCarbon PyTorch DataLoader.

The tests use fake readers, so they only need numpy and torch (no CarbonData dataset, PySpark or Java).
"""

import collections

import numpy as np
import pytest
import torch

from pycarbon.integration.pytorch import DataLoader

SampleRow = collections.namedtuple('SampleRow', ['id', 'value'])
BatchRow = collections.namedtuple('BatchRow', ['id', 'value'])


class FakeReader(object):
  """A minimal stand-in for the PyCarbon reader returning namedtuple rows."""

  def __init__(self, rows, batched_output=False, fail=False):
    self._rows = rows
    self.batched_output = batched_output
    self._fail = fail
    self.stop_calls = 0
    self.join_calls = 0
    self.reset_calls = 0

  def __iter__(self):
    if self._fail:
      raise RuntimeError('reader failed')
    return iter(self._rows)

  def stop(self):
    self.stop_calls += 1

  def join(self):
    self.join_calls += 1

  def reset(self):
    self.reset_calls += 1


def _make_rows(num_rows=5):
  return [SampleRow(id=np.int64(i), value=np.float32(i)) for i in range(num_rows)]


def _make_batched_rows(batch_sizes=(3, 3)):
  rows = []
  offset = 0
  for size in batch_sizes:
    rows.append(BatchRow(id=np.arange(offset, offset + size, dtype=np.int64),
                         value=np.arange(offset, offset + size, dtype=np.float32)))
    offset += size
  return rows


class TestDataLoaderBatching(object):
  def test_yields_batches(self):
    batches = list(DataLoader(FakeReader(_make_rows(5)), batch_size=2))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3], [4]]
    assert all(isinstance(batch['id'], torch.Tensor) for batch in batches)

  def test_drop_last(self):
    batches = list(DataLoader(FakeReader(_make_rows(5)), batch_size=2, drop_last=True))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3]]

  def test_drop_last_exact_multiple(self):
    batches = list(DataLoader(FakeReader(_make_rows(4)), batch_size=2, drop_last=True))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3]]

  def test_drop_last_drops_only_batch(self):
    assert list(DataLoader(FakeReader(_make_rows(1)), batch_size=2, drop_last=True)) == []

  def test_invalid_arguments(self):
    reader = FakeReader(_make_rows(2))
    with pytest.raises(ValueError):
      DataLoader(reader, batch_size=0)
    with pytest.raises(ValueError):
      DataLoader(reader, shuffling_queue_capacity=-1)


class TestDataLoaderBatchedReader(object):
  def test_batched_reader_is_split_into_rows(self):
    batches = list(DataLoader(FakeReader(_make_batched_rows((3, 3)), batched_output=True), batch_size=2))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3], [4, 5]]
    assert [batch['value'].tolist() for batch in batches] == [[0.0, 1.0], [2.0, 3.0], [4.0, 5.0]]

  def test_batched_reader_with_drop_last(self):
    batches = list(DataLoader(FakeReader(_make_batched_rows((2, 3)), batched_output=True), batch_size=2,
                              drop_last=True))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3]]

  def test_batched_reader_without_batching(self):
    loader = DataLoader(FakeReader(_make_batched_rows((4,)), batched_output=True), batch_size=4)
    batches = list(loader)
    assert len(batches) == 1
    assert batches[0]['id'].tolist() == [0, 1, 2, 3]


class TestDataLoaderShuffling(object):
  def test_no_shuffling_keeps_order(self):
    batches = list(DataLoader(FakeReader(_make_rows(10)), batch_size=3, shuffling_queue_capacity=0))
    assert [batch['id'].tolist() for batch in batches] == [[0, 1, 2], [3, 4, 5], [6, 7, 8], [9]]

  def test_shuffling_queue_yields_every_row_once(self):
    np.random.seed(0)
    batches = list(DataLoader(FakeReader(_make_rows(100)), batch_size=7, shuffling_queue_capacity=17))
    ids = [row_id for batch in batches for row_id in batch['id'].tolist()]
    assert sorted(ids) == list(range(100))
    assert len(batches[-1]['id']) == 100 % 7
    # With 100 rows and a 17 rows buffer the order must change
    assert ids != list(range(100))

  def test_shuffling_queue_capacity_one(self):
    batches = list(DataLoader(FakeReader(_make_rows(5)), batch_size=2, shuffling_queue_capacity=1))
    ids = [row_id for batch in batches for row_id in batch['id'].tolist()]
    assert sorted(ids) == list(range(5))

  def test_shuffling_queue_with_drop_last(self):
    batches = list(DataLoader(FakeReader(_make_rows(10)), batch_size=4, drop_last=True,
                              shuffling_queue_capacity=5))
    ids = [row_id for batch in batches for row_id in batch['id'].tolist()]
    assert len(batches) == 2
    assert len(ids) == 8
    assert len(set(ids)) == 8
    assert set(ids).issubset(set(range(10)))


class TestDataLoaderIteration(object):
  def test_second_iteration_resets_reader(self):
    reader = FakeReader(_make_rows(5))
    loader = DataLoader(reader, batch_size=2)
    first_pass = [batch['id'].tolist() for batch in loader]
    second_pass = [batch['id'].tolist() for batch in loader]
    assert first_pass == second_pass == [[0, 1], [2, 3], [4]]
    assert reader.reset_calls == 1

  def test_parallel_iteration_raises(self):
    loader = DataLoader(FakeReader(_make_rows(5)), batch_size=2)
    first = iter(loader)
    next(first)
    with pytest.raises(RuntimeError, match='finish a full pass'):
      next(iter(loader))

  def test_failed_iteration_is_reported_on_next_iteration(self):
    loader = DataLoader(FakeReader(_make_rows(3), fail=True), batch_size=2)
    with pytest.raises(RuntimeError, match='reader failed'):
      list(loader)
    with pytest.raises(RuntimeError, match='last iteration failed'):
      list(loader)

  def test_context_manager_stops_and_joins_reader(self):
    reader = FakeReader(_make_rows(3))
    with DataLoader(reader, batch_size=2) as loader:
      assert len(list(loader)) == 2
    assert reader.stop_calls == 1
    assert reader.join_calls == 1
