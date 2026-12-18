# Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Buffer validation in the nanobind BindingClient.Write wrapper."""

import pytest


@pytest.fixture
def client():
    core = pytest.importorskip("dingofs._dingofs_core")
    return core.BindingClient()


@pytest.mark.parametrize("data,size", [
    (b"abcd", 10),
    (b"", 1),
    (bytearray(4), 5),
    (memoryview(b"abcd"), 8),
])
def test_write_rejects_oversized_buffer_request(client, data, size):
    with pytest.raises(ValueError, match=rf"{size}.*{len(data)}"):
        client.Write(1, data, size, 0, 0)


def test_write_rejects_negative_size(client):
    with pytest.raises(TypeError):
        client.Write(1, b"abcd", -1, 0, 0)


@pytest.mark.parametrize("data,size", [
    (b"abcd", 0),
    (b"abcd", None),
    (b"abcd", 2),
    (b"abcd", 4),
    (b"", 0),
    (b"", None),
])
def test_write_valid_sizes_pass_buffer_validation(client, data, size):
    # Reaching the backend confirms validation passed without a mount.
    status, written = client.Write(0, data, size, 0, 0)
    assert not status.ok()
    assert written == 0


def test_write_releases_buffer_on_validation_error(client):
    data = bytearray(4)
    with pytest.raises(ValueError):
        client.Write(1, data, 5, 0, 0)
    data.append(1)  # Raises BufferError if the view is still exported.
