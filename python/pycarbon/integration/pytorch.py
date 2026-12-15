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


"""A set of PyTorch specific helper functions"""

import collections.abc
import decimal
import logging

import numpy as np
from torch.utils.data.dataloader import default_collate

_string_classes = (str, bytes)

logger = logging.getLogger(__name__)

_PARALLEL_ITER_ERROR = ('You must finish a full pass of the PyCarbon DataLoader before making another pass from the '
                        'beginning. If you need to terminate early and restart from the beginning, please re-create '
                        'the reader and the data loader.')


def _sanitize_pytorch_types(row_as_dict):
  """Promotes values types in a dictionary to the types supported by pytorch. Raises an error if type is clear error
  if the type can not be promoted.

  The parameter is modified in-place.

  int8, uint16 are promoted to int32; uint32 -> int64;
  numpy string_, unicode_, object arrays are not supported.

  :param dict[str,obj] row_as_dict: a dictionary of key-value pairs. The values types are promoted to
      pytorch compatible.
  :return: None
  """
  for name, value in row_as_dict.items():
    # PyTorch supported types are: double, float, float16, int64, int32, and uint8
    if isinstance(value, np.ndarray):
      if value.dtype == np.int8:
        row_as_dict[name] = value.astype(np.int16)
      elif value.dtype == np.uint16:
        row_as_dict[name] = value.astype(np.int32)
      elif value.dtype == np.uint32:
        row_as_dict[name] = value.astype(np.int64)
      elif value.dtype == np.bool_:
        row_as_dict[name] = value.astype(np.uint8)
      elif value.dtype.kind in 'SUOT':
        # 'S' bytes, 'U' unicode, 'O' object and 'T' numpy 2 variable-width string arrays are not supported
        raise TypeError('Pytorch does not support arrays of string classes. Found in field {}'.format(name))
    elif isinstance(value, np.bool_):
      row_as_dict[name] = np.uint8(value)
    elif value is None:
      raise TypeError('Pytorch does not support nullable fields. Found None in {}'.format(name))


def decimal_friendly_collate(batch):
  """A wrapper on top of ``default_collate`` function that allows decimal.Decimal types to be collated.

  We use ``decimal.Decimal`` types in dataset to represent timestamps. PyTorch's ``default_collate``
  implementation does not support collating ``decimal.Decimal`` types. ``decimal_friendly_collate`` collates
  ``decimal.Decimal`` separately and then combines with the rest of the fields collated by a standard
  ``default_collate``.

  :param batch: A list of dictionaries to collate
  :return: A dictionary of lists/pytorch.Tensor types
  """

  if isinstance(batch[0], decimal.Decimal):
    return batch
  elif isinstance(batch[0], collections.abc.Mapping):
    return {key: decimal_friendly_collate([d[key] for d in batch]) for key in batch[0]}
  elif isinstance(batch[0], _string_classes):
    return batch
  elif isinstance(batch[0], collections.abc.Sequence):
    transposed = zip(*batch)
    return [decimal_friendly_collate(samples) for samples in transposed]
  else:
    return default_collate(batch)


class _NoopShufflingBuffer(object):
  """A no-op shuffling buffer: items are retrieved in the same order they were added."""

  def __init__(self):
    self._items = []

  def add_many(self, items):
    self._items.extend(items)

  def retrieve(self):
    return self._items.pop(0)

  def can_retrieve(self):
    return len(self._items) > 0

  def finish(self):
    pass


class _RandomShufflingBuffer(object):
  """A random shuffling buffer: items are added to the buffer and retrieved in a random order.

  Items may be retrieved once ``min_after_retrieve`` items were added to the buffer. Once ``finish`` is called,
  items can be retrieved until the buffer is empty.
  """

  def __init__(self, shuffling_buffer_capacity, min_after_retrieve, extra_capacity=1000):
    self._extra_capacity = extra_capacity
    self._items = [None] * (shuffling_buffer_capacity + self._extra_capacity)
    self._shuffling_queue_capacity = shuffling_buffer_capacity
    self._min_after_retrieve = min_after_retrieve
    self._size = 0
    self._done_adding = False

  def add_many(self, items):
    if self._done_adding:
      raise RuntimeError('Can not call add_many after finish() was called.')
    if not self.can_add():
      raise RuntimeError('Can not add items. Check the return value of can_add() to check if more items can be added.')
    expected_size = self._size + len(items)
    maximal_capacity = self._shuffling_queue_capacity + self._extra_capacity
    if expected_size > maximal_capacity:
      raise RuntimeError('Attempt to add more elements than the capacity allows. '
                         'Current size: {}, new size {}, maximum allowed: {}'.format(
                           self._size, expected_size, maximal_capacity))
    self._items[self._size:self._size + len(items)] = items
    self._size = expected_size

  def retrieve(self):
    if not self._done_adding and not self.can_retrieve():
      raise RuntimeError('Can not retrieve items. Check the return value of can_retrieve() to check if any items '
                         'are available.')
    random_index = np.random.randint(0, self._size)
    return_value = self._items[random_index]
    self._items[random_index] = self._items[self._size - 1]
    self._items[self._size - 1] = None
    self._size -= 1
    return return_value

  def can_add(self):
    return self._size < self._shuffling_queue_capacity and not self._done_adding

  def can_retrieve(self):
    return self._size >= self._min_after_retrieve or (self._done_adding and self._size > 0)

  def finish(self):
    self._done_adding = True


class DataLoader(object):
  """
  A data loader adaptor for ``torch.utils.data.DataLoader``.

  This class iterates and returns items from the Reader in batches.

  This loader can be used as an iterator and will terminate when the reader used in the construction of the class
  runs out of samples. Once the last batch was returned, the loader can be iterated again: the underlying reader is
  reset before the new pass.

  Readers created with ``make_reader(..., is_batch=True)`` or ``make_batch_carbon_reader`` return a batch of rows on
  every iteration. The loader splits these batches into rows and re-batches them to ``batch_size``, so that every
  yielded batch contains ``batch_size`` samples (except for the last one, unless ``drop_last`` is set).
  """

  def __init__(self, reader, batch_size=1, collate_fn=decimal_friendly_collate, drop_last=False,
               shuffling_queue_capacity=0):
    """
    Initializes a data loader object, with a default collate.

    Number of epochs is defined by the configuration of the reader argument.

    An optional shuffling queue is created if ``shuffling_queue_capacity`` is greater than 0. No samples will be
    returned to a user by the ``DataLoader`` until the queue is full. After that, batches of ``batch_size``
    will be created by uniformly sampling the shuffling queue. Once no more samples are available from the data
    reader, the shuffling queue is allowed to be consumed till no further samples are available.

    :param reader: Reader instance
    :param batch_size: the number of items to return per batch
    :param collate_fn: an optional callable to merge a list of samples to form a mini-batch.
    :param drop_last: if True, drop the last incomplete batch. Defaults to False.
    :param shuffling_queue_capacity: capacity of the row-level shuffling buffer. If set to 0 (default), no row-level
      shuffling is done (only blocklets are shuffled by the reader, see the ``shuffle`` argument of ``make_reader``).
    """
    if batch_size < 1:
      raise ValueError('batch_size should be a positive integer, got {}'.format(batch_size))
    if shuffling_queue_capacity < 0:
      raise ValueError('shuffling_queue_capacity should be non-negative, got {}'.format(shuffling_queue_capacity))

    self.reader = reader
    self.batch_size = batch_size
    self.collate_fn = collate_fn
    self.drop_last = drop_last
    self.shuffling_queue_capacity = shuffling_queue_capacity
    self._in_iter = None
    self._error = None

  def __iter__(self):
    """
    The Data Loader iterator stops the for-loop when reader runs out of samples.
    """
    if self._error is not None:
      raise RuntimeError('Cannot start a new iteration because the last iteration failed with error {}.'
                         .format(repr(self._error)))
    if self._in_iter:
      raise RuntimeError(_PARALLEL_ITER_ERROR)
    if self._in_iter is not None:
      self.reader.reset()
      logger.warning('Start a new pass of PyCarbon DataLoader, reset underlying PyCarbon reader to position 0.')
    self._in_iter = True
    try:
      for batch in self._iter_impl():
        yield batch
    except Exception as e:
      self._error = e
      raise
    finally:
      self._in_iter = False

  def _iter_impl(self):
    """
    The Data Loader iterator stops the for-loop when reader runs out of samples.
    """
    if self.shuffling_queue_capacity > 0:
      # We can not know what is the reasonable number to use for the extra capacity, so we set a huge number
      # and give up on the unbound growth protection mechanism.
      shuffling_buffer = _RandomShufflingBuffer(self.shuffling_queue_capacity,
                                                min_after_retrieve=max(1, self.shuffling_queue_capacity - 1),
                                                extra_capacity=100000000)
    else:
      shuffling_buffer = _NoopShufflingBuffer()

    batch = []
    for row in self.reader:
      # Default collate does not work nicely on namedtuples and treat them as lists
      # Using dict will result in the yielded structures being dicts as well
      row_as_dict = row._asdict()
      for name, value in list(row_as_dict.items()):
        # Batched readers may return pandas objects, normalize them to numpy arrays
        if not isinstance(value, np.ndarray) and hasattr(value, 'to_numpy'):
          row_as_dict[name] = value.to_numpy()
      # Promote some types that are incompatible with pytorch to be pytorch friendly.
      _sanitize_pytorch_types(row_as_dict)

      if getattr(self.reader, 'batched_output', False):
        # The reader returned a batch of rows, transpose it into individual rows
        keys = list(row_as_dict.keys())
        rows = [dict(zip(keys, values)) for values in zip(*(row_as_dict[key] for key in keys))]
      else:
        rows = [row_as_dict]

      shuffling_buffer.add_many(rows)
      for ready_batch in self._yield_batches(shuffling_buffer, batch):
        yield ready_batch

    # Once the reader can not read new rows, we might still have a bunch of rows waiting in the shuffling buffer.
    # Telling the shuffling buffer that we are finished allows to deplete it completely.
    shuffling_buffer.finish()
    for ready_batch in self._yield_batches(shuffling_buffer, batch):
      yield ready_batch

    # Yield the last and partial batch
    if batch and not self.drop_last:
      yield self.collate_fn(batch)

  def _yield_batches(self, shuffling_buffer, batch):
    while shuffling_buffer.can_retrieve():
      batch.append(shuffling_buffer.retrieve())
      if len(batch) == self.batch_size:
        yield self.collate_fn(batch)
        del batch[:]

  # Functions needed to treat data loader as a context manager
  def __enter__(self):
    return self

  def __exit__(self, exc_type, exc_val, exc_tb):
    self.reader.stop()
    self.reader.join()
