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


"""Unit tests for the PyTorch integration.

The tests use a fake reader, so they only need numpy and torch (no CarbonData dataset, PySpark or Java).
"""

import collections
import decimal

import numpy as np
import pytest
import torch

from pycarbon.integration.pytorch import DataLoader, decimal_friendly_collate, _sanitize_pytorch_types

SampleRow = collections.namedtuple('SampleRow', ['id', 'value', 'image'])


class FakeReader(object):
  """A minimal stand-in for the PyCarbon reader returning namedtuple rows."""

  def __init__(self, rows):
    self._rows = rows
    self.stopped = False
    self.joined = False

  def __iter__(self):
    return iter(self._rows)

  def stop(self):
    self.stopped = True

  def join(self):
    self.joined = True


def _make_rows(num_rows=5):
  return [SampleRow(id=np.int64(i),
                    value=np.array([i, i + 1], dtype=np.int32),
                    image=np.full((2, 2), i, dtype=np.uint8)) for i in range(num_rows)]


class TestDecimalFriendlyCollate(object):
  def test_collates_dict_of_numpy_arrays(self):
    batch = [{'id': np.int64(0), 'image': np.zeros((2, 2), dtype=np.uint8)},
             {'id': np.int64(1), 'image': np.ones((2, 2), dtype=np.uint8)}]
    result = decimal_friendly_collate(batch)
    assert isinstance(result, dict)
    assert result['id'].dtype == torch.int64
    assert result['id'].tolist() == [0, 1]
    assert result['image'].shape == (2, 2, 2)
    assert result['image'].dtype == torch.uint8

  def test_keeps_decimals_as_list(self):
    batch = [decimal.Decimal('1.1'), decimal.Decimal('2.2')]
    assert decimal_friendly_collate(batch) == batch

  def test_keeps_strings_and_bytes_as_list(self):
    assert decimal_friendly_collate(['a', 'b']) == ['a', 'b']
    assert decimal_friendly_collate([b'a', b'b']) == [b'a', b'b']

  def test_collates_sequences(self):
    batch = [(torch.tensor([1]), 'a'), (torch.tensor([2]), 'b')]
    result = decimal_friendly_collate(batch)
    assert isinstance(result, list)
    assert torch.equal(result[0], torch.tensor([[1], [2]]))
    assert result[1] == ('a', 'b')

  def test_mixed_decimal_and_numeric_fields(self):
    batch = [{'ts': decimal.Decimal('1'), 'x': np.int32(1)},
             {'ts': decimal.Decimal('2'), 'x': np.int32(2)}]
    result = decimal_friendly_collate(batch)
    assert result['ts'] == [decimal.Decimal('1'), decimal.Decimal('2')]
    assert result['x'].tolist() == [1, 2]


class TestSanitizePytorchTypes(object):
  def test_promotes_unsupported_dtypes(self):
    row = {
      'int8': np.array([1, 2], dtype=np.int8),
      'uint16': np.array([1, 2], dtype=np.uint16),
      'uint32': np.array([1, 2], dtype=np.uint32),
      'bool_array': np.array([True, False]),
      'bool_scalar': np.bool_(True),
      'int32': np.array([1, 2], dtype=np.int32),
    }
    _sanitize_pytorch_types(row)
    assert row['int8'].dtype == np.int16
    assert row['uint16'].dtype == np.int32
    assert row['uint32'].dtype == np.int64
    assert row['bool_array'].dtype == np.uint8
    assert row['bool_scalar'].dtype == np.uint8
    assert row['int32'].dtype == np.int32

  @pytest.mark.parametrize('value', [
    np.array(['a', 'b']),
    np.array([b'a', b'b']),
    np.array([{'a': 1}], dtype=object),
  ])
  def test_rejects_string_and_object_arrays(self, value):
    row = {'field': value}
    with pytest.raises(TypeError, match='does not support arrays of string classes'):
      _sanitize_pytorch_types(row)

  def test_rejects_numpy2_variable_width_string_array(self):
    string_dtype = getattr(getattr(np, 'dtypes', None), 'StringDType', None)
    if string_dtype is None:
      pytest.skip('numpy.dtypes.StringDType is only available in numpy 2')
    row = {'field': np.array(['a', 'b'], dtype=string_dtype())}
    with pytest.raises(TypeError, match='does not support arrays of string classes'):
      _sanitize_pytorch_types(row)

  def test_rejects_none(self):
    row = {'field': None}
    with pytest.raises(TypeError, match='does not support nullable fields'):
      _sanitize_pytorch_types(row)


class TestDataLoader(object):
  def test_yields_batches(self):
    reader = FakeReader(_make_rows(5))
    batches = list(DataLoader(reader, batch_size=2))
    assert len(batches) == 3
    assert [batch['id'].tolist() for batch in batches] == [[0, 1], [2, 3], [4]]
    assert [batch['value'].shape for batch in batches] == [(2, 2), (2, 2), (1, 2)]
    assert [batch['image'].shape for batch in batches] == [(2, 2, 2), (2, 2, 2), (1, 2, 2)]
    assert all(isinstance(batch['image'], torch.Tensor) for batch in batches)

  def test_default_batch_size_is_one(self):
    batches = list(DataLoader(FakeReader(_make_rows(3))))
    assert len(batches) == 3
    assert [batch['id'].tolist() for batch in batches] == [[0], [1], [2]]

  def test_empty_reader(self):
    assert list(DataLoader(FakeReader([]), batch_size=2)) == []

  def test_decimal_values_survive_loading(self):
    rows = [SampleRow(id=np.int64(i), value=decimal.Decimal(i), image=np.zeros(2, dtype=np.uint8))
            for i in range(2)]
    batch = next(iter(DataLoader(FakeReader(rows), batch_size=2)))
    assert batch['value'] == [decimal.Decimal(0), decimal.Decimal(1)]

  def test_custom_collate_fn(self):
    seen = []

    def collate_fn(batch):
      seen.append(len(batch))
      return len(batch)

    loader = DataLoader(FakeReader(_make_rows(3)), batch_size=2, collate_fn=collate_fn)
    assert list(loader) == [2, 1]
    assert seen == [2, 1]

  def test_context_manager_stops_and_joins_reader(self):
    reader = FakeReader(_make_rows(3))
    with DataLoader(reader, batch_size=2) as loader:
      assert len(list(loader)) == 2
      assert not reader.stopped
    assert reader.stopped
    assert reader.joined
