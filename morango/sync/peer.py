"""
Transport-neutral values that describe the state of a sync peer.
"""

from morango.constants import transfer_stages
from morango.constants import transfer_statuses

# Must match the ``TransferSession`` model fields and the ``TransferSessionSerializer`` keys.
_FIELDS = (
    "id",
    "filter",
    "push",
    "records_total",
    "records_transferred",
    "transfer_stage",
    "transfer_stage_status",
    "server_fsic",
    "client_fsic",
)

# Marks a required field.
_REQUIRED = object()


def _check(name, value, expected, default=_REQUIRED):
    if value is None:
        if default is _REQUIRED:
            raise ValueError(f"{name}: expected {expected.__name__}, got None")
        return default
    # A JSON true must not pass as a count.
    if not isinstance(value, expected) or (expected is int and isinstance(value, bool)):
        raise ValueError(f"{name}: expected {expected.__name__}, got {value!r}")
    return value


def _check_choice(name, value, choices):
    value = _check(name, value, str, default=None)
    if value is None:
        return None
    # A str subclass can return a different value from __str__.
    value = str(value)
    if value not in choices:
        raise ValueError(f"{name}: expected one of {sorted(choices)}, got {value!r}")
    return value


class PeerTransferSession(object):
    """
    The state of a transfer session as the peer stores it.

    Fields:

    - ``id``: Shared by the local and peer rows.
    - ``filter``: The serialized ``Filter`` of the partitions that the transfer covers.
    - ``push``: ``True`` if the client sends records to the server.
    - ``records_total``: The number of Buffer records that the producer queued, or ``None``
      until it queues.
    - ``records_transferred``: On a pull, the client uses it as the offset of the next chunk.
    - ``server_fsic``: The JSON-encoded FSICs of the server role in the sync session.
    - ``client_fsic``: The JSON-encoded FSICs of the client role in the sync session.
    """

    __slots__ = tuple("_" + name for name in _FIELDS)

    def __init__(
        self,
        id,
        filter,
        push,
        records_total=None,
        records_transferred=0,
        transfer_stage=None,
        transfer_stage_status=None,
        server_fsic="{}",
        client_fsic="{}",
    ):
        """
        :raises ValueError: If a field has the wrong type, a required field is ``None``, or the
            stage or status is not a known constant
        """
        self._id = _check("id", id, str)
        self._filter = _check("filter", filter, str)
        self._push = _check("push", push, bool)
        self._records_total = _check("records_total", records_total, int, default=None)
        self._records_transferred = _check(
            "records_transferred", records_transferred, int, default=0
        )
        self._transfer_stage = _check_choice("transfer_stage", transfer_stage, transfer_stages.ALL)
        self._transfer_stage_status = _check_choice(
            "transfer_stage_status", transfer_stage_status, transfer_statuses.ALL
        )
        self._server_fsic = _check("server_fsic", server_fsic, str, default="{}")
        self._client_fsic = _check("client_fsic", client_fsic, str, default="{}")

    @classmethod
    def from_api_json(cls, data):
        """
        Build the value from a ``TransferSessionSerializer`` response of a network peer.

        :param data: The decoded JSON response
        :type data: dict
        :raises ValueError: If ``data`` is not a dict, or a field is invalid
        """
        if not isinstance(data, dict):
            raise ValueError(f"expected a dict of transfer session fields, got {data!r}")
        # Peers older than 0.6 send no stage keys.
        return cls(**{name: data.get(name) for name in _FIELDS})

    @classmethod
    def from_model(cls, transfer_session):
        """
        Build the value from a saved or unsaved ``TransferSession`` instance.

        :type transfer_session: morango.models.core.TransferSession
        :raises ValueError: If a field is invalid
        """
        return cls(**{name: getattr(transfer_session, name) for name in _FIELDS})

    @property
    def id(self):
        return self._id

    @property
    def filter(self):
        return self._filter

    @property
    def push(self):
        return self._push

    @property
    def records_total(self):
        return self._records_total

    @property
    def records_transferred(self):
        return self._records_transferred

    @property
    def transfer_stage(self):
        return self._transfer_stage

    @property
    def transfer_stage_status(self):
        return self._transfer_stage_status

    @property
    def server_fsic(self):
        return self._server_fsic

    @property
    def client_fsic(self):
        return self._client_fsic

    def _key(self):
        return tuple(getattr(self, name) for name in _FIELDS)

    def __eq__(self, other):
        if type(other) is not type(self):
            return NotImplemented
        return self._key() == other._key()

    def __hash__(self):
        return hash(self._key())

    def __repr__(self):
        fields = ", ".join(f"{name}={getattr(self, name)!r}" for name in _FIELDS)
        return f"{type(self).__name__}({fields})"
