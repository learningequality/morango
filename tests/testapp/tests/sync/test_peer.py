import uuid

from django.test import SimpleTestCase
from django.utils import timezone

from morango.api.serializers import TransferSessionSerializer
from morango.constants import transfer_stages
from morango.constants import transfer_statuses
from morango.models.core import TransferSession
from morango.sync.peer import PeerTransferSession

FIELDS = (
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

WRONG_TYPE_CASES = (
    [
        (field, bad)
        for field in ("records_total", "records_transferred")
        for bad in ("3", 3.0, True, float("inf"), [])
    ]
    + [(field, bad) for field in ("transfer_stage", "transfer_stage_status") for bad in ([], {})]
    + [("push", "false"), ("push", 1)]
    + [(field, {}) for field in ("id", "filter", "server_fsic", "client_fsic")]
)


def _kwargs(**overrides):
    kwargs = dict(
        id=uuid.uuid4().hex,
        filter="p1\np2",
        push=True,
        records_total=10,
        records_transferred=4,
        transfer_stage=transfer_stages.TRANSFERRING,
        transfer_stage_status=transfer_statuses.STARTED,
        server_fsic='{"a": 1}',
        client_fsic='{"b": 2}',
    )
    kwargs.update(overrides)
    return kwargs


def _changed(field, value):
    """Return a valid value for ``field`` that differs from ``value``."""
    if field in ("records_total", "records_transferred"):
        return value + 1
    if field == "push":
        return not value
    if field == "transfer_stage":
        return transfer_stages.CLEANUP
    if field == "transfer_stage_status":
        return transfer_statuses.ERRORED
    return value + "x"


class PeerTransferSessionConstructorTestCase(SimpleTestCase):
    def test_fields(self):
        kwargs = _kwargs()
        value = PeerTransferSession(**kwargs)
        for field in FIELDS:
            with self.subTest(field=field):
                self.assertEqual(getattr(value, field), kwargs[field])

    def test_unknown_stage(self):
        with self.assertRaises(ValueError):
            PeerTransferSession(**_kwargs(transfer_stage="bogus"))

    def test_unknown_status(self):
        with self.assertRaises(ValueError):
            PeerTransferSession(**_kwargs(transfer_stage_status="bogus"))

    def test_wrong_types(self):
        for field, bad in WRONG_TYPE_CASES:
            with self.subTest(field=field, value=bad):
                with self.assertRaises(ValueError):
                    PeerTransferSession(**_kwargs(**{field: bad}))

    def test_error_message(self):
        with self.assertRaises(ValueError) as cm:
            PeerTransferSession(**_kwargs(records_total="3"))
        self.assertIn("records_total", str(cm.exception))
        self.assertIn("'3'", str(cm.exception))

    def test_none_defaults(self):
        value = PeerTransferSession(
            **_kwargs(
                records_total=None,
                records_transferred=None,
                transfer_stage=None,
                transfer_stage_status=None,
                server_fsic=None,
                client_fsic=None,
            )
        )
        self.assertIsNone(value.records_total)
        self.assertEqual(value.records_transferred, 0)
        self.assertIsNone(value.transfer_stage)
        self.assertIsNone(value.transfer_stage_status)
        self.assertEqual(value.server_fsic, "{}")
        self.assertEqual(value.client_fsic, "{}")

    def test_none_rejected(self):
        for field in ("id", "filter", "push"):
            with self.subTest(field=field):
                with self.assertRaises(ValueError):
                    PeerTransferSession(**_kwargs(**{field: None}))

    def test_stage_instance_stored_as_str(self):
        value = PeerTransferSession(
            **_kwargs(transfer_stage=transfer_stages.stage(transfer_stages.QUEUING))
        )
        self.assertIs(type(value.transfer_stage), str)
        self.assertEqual(value.transfer_stage, transfer_stages.QUEUING)

    def test_stage_checked_after_str(self):
        class Disguised(str):
            def __str__(self):
                return "bogus"

        with self.assertRaises(ValueError):
            PeerTransferSession(**_kwargs(transfer_stage=Disguised(transfer_stages.QUEUING)))

    def test_immutable_fields(self):
        value = PeerTransferSession(**_kwargs())
        for field in FIELDS:
            with self.subTest(field=field):
                with self.assertRaises(AttributeError):
                    setattr(value, field, getattr(value, field))

    def test_no_new_attributes(self):
        value = PeerTransferSession(**_kwargs())
        with self.assertRaises(AttributeError):
            value.extra = 1

    def test_equality_and_hash(self):
        kwargs = _kwargs()
        a = PeerTransferSession(**kwargs)
        b = PeerTransferSession(**kwargs)
        self.assertEqual(a, b)
        self.assertFalse(a != b)
        self.assertEqual(hash(a), hash(b))
        self.assertEqual(len({a, b}), 1)

    def test_inequality_per_field(self):
        kwargs = _kwargs()
        a = PeerTransferSession(**kwargs)
        for field in FIELDS:
            with self.subTest(field=field):
                b = PeerTransferSession(**dict(kwargs, **{field: _changed(field, kwargs[field])}))
                self.assertNotEqual(a, b)
                self.assertTrue(a != b)

    def test_not_equal_to_tuple(self):
        value = PeerTransferSession(**_kwargs())
        self.assertNotEqual(value, tuple(getattr(value, field) for field in FIELDS))

    def test_not_equal_to_subclass(self):
        class Subclass(PeerTransferSession):
            __slots__ = ()

        kwargs = _kwargs()
        base = PeerTransferSession(**kwargs)
        sub = Subclass(**kwargs)
        self.assertFalse(base == sub)
        self.assertTrue(base != sub)

    def test_repr(self):
        value = PeerTransferSession(**_kwargs())
        text = repr(value)
        self.assertTrue(text.startswith("PeerTransferSession("))
        self.assertIn("id=" + repr(value.id), text)


def _transfer_session(**overrides):
    """Non-default counts and FSICs let the contract test catch a key that the serializer drops."""
    kwargs = dict(
        id=uuid.uuid4().hex,
        sync_session_id=uuid.uuid4().hex,
        filter="p1\np2",
        push=True,
        records_total=10,
        records_transferred=4,
        server_fsic='{"a": 1}',
        client_fsic='{"b": 2}',
        last_activity_timestamp=timezone.now(),
    )
    kwargs.update(overrides)
    return TransferSession(**kwargs)


# Proves that the serializer and from_model() need no database.
class PeerTransferSessionAdapterTestCase(SimpleTestCase):
    def test_api_json_matches_model(self):
        states = [
            (None, None),
            (transfer_stages.QUEUING, transfer_statuses.STARTED),
        ]
        for push in (True, False):
            for stage, status in states:
                with self.subTest(push=push, stage=stage, status=status):
                    ts = _transfer_session(
                        push=push, transfer_stage=stage, transfer_stage_status=status
                    )
                    data = TransferSessionSerializer(ts).data
                    from_api = PeerTransferSession.from_api_json(data)
                    from_model = PeerTransferSession.from_model(ts)
                    self.assertEqual(from_api, from_model)

    def test_model_stage_instance(self):
        ts = _transfer_session(transfer_stage=transfer_stages.stage(transfer_stages.QUEUING))
        value = PeerTransferSession.from_model(ts)
        self.assertIs(type(value.transfer_stage), str)
        expected = PeerTransferSession.from_model(
            _transfer_session(id=ts.id, transfer_stage=transfer_stages.QUEUING)
        )
        self.assertEqual(value, expected)

    def test_legacy_json(self):
        data = _kwargs()
        del data["transfer_stage"]
        del data["transfer_stage_status"]
        value = PeerTransferSession.from_api_json(data)
        self.assertIsNone(value.transfer_stage)
        self.assertIsNone(value.transfer_stage_status)

    def test_api_json_unknown_stage_and_status(self):
        for field in ("transfer_stage", "transfer_stage_status"):
            with self.subTest(field=field):
                with self.assertRaises(ValueError):
                    PeerTransferSession.from_api_json(_kwargs(**{field: "bogus"}))

    def test_api_json_wrong_types(self):
        for field, bad in WRONG_TYPE_CASES:
            with self.subTest(field=field, value=bad):
                with self.assertRaises(ValueError):
                    PeerTransferSession.from_api_json(_kwargs(**{field: bad}))

    def test_model_none_defaults(self):
        defaults = {
            "records_total": None,
            "records_transferred": 0,
            "server_fsic": "{}",
            "client_fsic": "{}",
        }
        for field, default in defaults.items():
            with self.subTest(field=field):
                value = PeerTransferSession.from_model(_transfer_session(**{field: None}))
                self.assertEqual(getattr(value, field), default)

    def test_api_json_missing_optional_keys(self):
        data = _kwargs()
        for field in ("records_total", "records_transferred", "server_fsic", "client_fsic"):
            del data[field]
        value = PeerTransferSession.from_api_json(data)
        self.assertIsNone(value.records_total)
        self.assertEqual(value.records_transferred, 0)
        self.assertEqual(value.server_fsic, "{}")
        self.assertEqual(value.client_fsic, "{}")

    def test_api_json_required_keys(self):
        for field in ("id", "filter", "push"):
            with self.subTest(field=field, case="missing"):
                data = _kwargs()
                del data[field]
                with self.assertRaises(ValueError):
                    PeerTransferSession.from_api_json(data)
            with self.subTest(field=field, case="null"):
                with self.assertRaises(ValueError):
                    PeerTransferSession.from_api_json(_kwargs(**{field: None}))

    def test_api_json_not_dict(self):
        with self.assertRaises(ValueError):
            PeerTransferSession.from_api_json([])
