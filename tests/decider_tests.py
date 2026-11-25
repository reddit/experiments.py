import contextlib
import json
import logging
import tempfile
import unittest

from copy import deepcopy
from importlib.metadata import version as package_version
from unittest import mock

from baseplate import RequestContext
from baseplate import ServerSpan
from baseplate.lib.events import DebugLogger
from packaging.version import Version
from reddit_edgecontext import ValidatedAuthenticationToken
from rust_decider import init as init_manifest_validator

from reddit_decider import Decider
from reddit_decider import decider_client_from_config
from reddit_decider import DeciderContext
from reddit_decider import DeciderContextFactory
from reddit_decider import EventType
from reddit_decider import init_decider_parser

logger = logging.getLogger()

DECIDER_SUPPORTS_PROPERTY_REGISTRY = Version(package_version("reddit-decider")) >= Version("1.18.1")
DECIDER_SUPPORTS_COHORT_FIELDS = Version(package_version("reddit-decider")) >= Version("1.19.1")
DECIDER_SUPPORTS_TARGETING_GATES = Version(package_version("reddit-decider")) >= Version("1.19.1")
DECIDER_SUPPORTS_MEGS_IN_HOLDOUT_GROUPS = Version(package_version("reddit-decider")) >= Version(
    "1.19.1"
)
DECIDER_SUPPORTS_SPLIT_PERCENTAGE = Version(package_version("reddit-decider")) >= Version("1.19.1")
DECIDER_SUPPORTS_REGEX = Version(package_version("reddit-decider")) >= Version("1.19.1")
DECIDER_SUPPORTS_PARENT = Version(package_version("reddit-decider")) >= Version("1.19.1")

COHORT_REGISTRY = {
    "id": 1337,
    "name": "$cohort_fields",
    "version": "1",
    "type": "dynamic_config",
    "enabled": False,
    "experiment": {"experiment_version": 1},
    "value_type": "Map",
    "value": {
        "$cohort_power_users": {
            "object_type": "user",
            "group_id": "cohort:power_users",
            "value_field": "power_users",
        }
    },
}

USER_ID = "t2_1234"
IS_LOGGED_IN = True
AD_ACCOUNT_ID = "t2_4321"
APP_NAME = "ios"
APP_VERSION = "0.0.0.0"
AUTH_CLIENT_ID = "token"
BUILD_NUMBER = 1
BUSINESS_ID = "t_some"
CANONICAL_URL = "www.test.com"
COOKIE_CREATED_TIMESTAMP = 1234
COUNTRY_CODE = "US"
DEVICE_ID = "abc"
EVENT_FIELDS = {
    "user_id": USER_ID,
    "logged_in": IS_LOGGED_IN,
    "cookie_created_timestamp": COOKIE_CREATED_TIMESTAMP,
}
LOID_CREATED_TIMESTAMP = 123456
LOCALE_CODE = "us_en"
ORIGIN_SERVICE = "origin"
SUBREDDIT_ID = "t5_123abc"


@contextlib.contextmanager
def create_temp_config_file(contents):
    with tempfile.NamedTemporaryFile() as f:
        f.write(json.dumps(contents).encode())
        f.seek(0)
        yield f


def decider_field_extractor(_request: RequestContext):
    return {
        "app_name": APP_NAME,
        "app_version": APP_VERSION,
        "build_number": BUILD_NUMBER,
        "canonical_url": CANONICAL_URL,
    }


def setup_decider(file_name, decider_context, mock_span, event_logger):
    try:
        rs_decider = init_decider_parser(file_name)
    except Exception as e:
        print(e)
        rs_decider = None

    return Decider(
        decider_context=decider_context,
        internal=rs_decider,
        server_span=mock_span,
        context_name="test",
        event_logger=event_logger,
    )


# Mock.log accepts a `self` kwarg, but baseplate's bound log(self, **kwargs) rejects it.
class BoundLogger:
    def __init__(self, recorder):
        self.recorder = recorder

    def log(self, **kwargs):
        self.recorder.log(**kwargs)


def first_occurrence_of_key_in(array, dict_key, name):
    return next((v for v in array if v[dict_key] == name), None)


@mock.patch("reddit_decider.FileWatcher")
class DeciderClientFromConfigTests(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.event_logger = mock.Mock(spec=DebugLogger)
        self.mock_span = mock.MagicMock(spec=ServerSpan)

    def test_make_client_without_timeout_set(self, file_watcher_mock):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name}, self.event_logger
            )
        self.assertIsInstance(decider_ctx_factory, DeciderContextFactory)
        file_watcher_mock.assert_called_once_with(
            path=f.name, parser=init_decider_parser, timeout=30.0, backoff=None
        )

    def test_timeout(self, file_watcher_mock):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
            )
        self.assertIsInstance(decider_ctx_factory, DeciderContextFactory)
        file_watcher_mock.assert_called_once_with(
            path=f.name, parser=init_decider_parser, timeout=2.0, backoff=None
        )

    def test_prefix(self, file_watcher_mock):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"r2_experiments.path": f.name, "r2_experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="r2_experiments.",
            )
        self.assertIsInstance(decider_ctx_factory, DeciderContextFactory)
        file_watcher_mock.assert_called_once_with(
            path=f.name, parser=init_decider_parser, timeout=2.0, backoff=None
        )


class DeciderContextTests(unittest.TestCase):
    def test_conversion_pixel_id(self):
        for pixel_id, fields, expected in (
            ("pixel_1", {}, "pixel_1"),
            (None, {"conversion_pixel_id": "pixel_2"}, "pixel_2"),
            ("pixel_1", {"conversion_pixel_id": "pixel_2"}, "pixel_1"),
            (None, {}, None),
        ):
            with self.subTest(pixel_id=pixel_id, fields=fields):
                original_fields = deepcopy(fields)
                context = DeciderContext(conversion_pixel_id=pixel_id, extracted_fields=fields)
                serialized = context.to_dict()
                self.assertEqual(serialized.get("conversion_pixel_id"), expected)
                self.assertEqual(serialized["other_fields"].get("conversion_pixel_id"), expected)
                self.assertEqual(context.to_event_dict().get("conversion_pixel_id"), expected)
                serialized["other_fields"]["conversion_pixel_id"] = "changed"
                self.assertEqual(context.to_dict().get("conversion_pixel_id"), expected)
                self.assertEqual(fields, original_fields)


class DeciderContextFactoryTests(unittest.TestCase):
    def setUp(self):
        super().setUp()

        self.event_logger = mock.Mock(spec=DebugLogger)
        self.mock_span = mock.MagicMock(spec=ServerSpan)
        self.mock_span.context = mock.Mock()
        self.mock_span.context.edge_context.user.event_fields = mock.Mock(return_value=EVENT_FIELDS)
        self.mock_span.context.edge_context.authentication_token = mock.Mock(
            spec=ValidatedAuthenticationToken
        )
        self.mock_span.context.edge_context.authentication_token.oauth_client_id = AUTH_CLIENT_ID
        self.mock_span.context.edge_context.authentication_token.loid_created_ms = (
            LOID_CREATED_TIMESTAMP
        )
        self.mock_span.context.edge_context.geolocation.country_code = COUNTRY_CODE
        self.mock_span.context.edge_context.locale.locale_code = LOCALE_CODE
        self.mock_span.context.edge_context.origin_service.name = ORIGIN_SERVICE
        self.mock_span.context.edge_context.device.id = DEVICE_ID

    def test_make_object_for_context_and_decider_context(self):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="experiments.",
                request_field_extractor=decider_field_extractor,
            )
        with self.assertLogs(logger, logging.WARN) as captured:
            # ensure no warnings are printed except for the dummy one
            # https://stackoverflow.com/a/61381576/4260179
            logger.warning("Dummy warning")
            decider = decider_ctx_factory.make_object_for_context(name="test", span=self.mock_span)
            assert len(captured.records) == 1
            self.assertEqual(["WARNING:root:Dummy warning"], captured.output)

        self.assertIsInstance(decider, Decider)

        decider_context = getattr(decider, "_decider_context")
        self.assertIsInstance(decider_context, DeciderContext)

        decider_ctx_dict = decider_context.to_dict()
        self.assertEqual(decider_ctx_dict["user_id"], USER_ID)
        self.assertEqual(decider_ctx_dict["country_code"], COUNTRY_CODE)
        self.assertEqual(decider_ctx_dict["user_is_employee"], True)
        self.assertEqual(decider_ctx_dict["logged_in"], IS_LOGGED_IN)
        self.assertEqual(decider_ctx_dict["device_id"], DEVICE_ID)
        self.assertEqual(decider_ctx_dict["locale"], LOCALE_CODE)
        self.assertEqual(decider_ctx_dict["origin_service"], ORIGIN_SERVICE)
        self.assertEqual(decider_ctx_dict["oauth_client_id"], AUTH_CLIENT_ID)
        self.assertEqual(
            decider_ctx_dict["cookie_created_timestamp"],
            self.mock_span.context.edge_context.user.event_fields().get("cookie_created_timestamp"),
        )
        self.assertEqual(decider_ctx_dict["loid_created_timestamp"], LOID_CREATED_TIMESTAMP)
        self.assertEqual(decider_ctx_dict["app_name"], APP_NAME)
        self.assertEqual(decider_ctx_dict["other_fields"]["app_name"], APP_NAME)
        self.assertEqual(decider_ctx_dict["app_version"], APP_VERSION)
        self.assertEqual(decider_ctx_dict["other_fields"]["app_version"], APP_VERSION)
        self.assertEqual(decider_ctx_dict["build_number"], BUILD_NUMBER)
        self.assertEqual(decider_ctx_dict["other_fields"]["build_number"], BUILD_NUMBER)
        self.assertEqual(decider_ctx_dict["canonical_url"], CANONICAL_URL)
        self.assertEqual(decider_ctx_dict["other_fields"]["canonical_url"], CANONICAL_URL)

        decider_event_dict = decider_context.to_event_dict()
        self.assertEqual(decider_event_dict["user_id"], USER_ID)
        self.assertEqual(decider_event_dict["user"]["id"], USER_ID)
        self.assertEqual(decider_event_dict["country_code"], COUNTRY_CODE)
        self.assertEqual(decider_event_dict["geo"]["country_code"], COUNTRY_CODE)
        self.assertEqual(decider_event_dict["user_is_employee"], True)
        self.assertEqual(decider_event_dict["user"]["is_employee"], True)
        self.assertEqual(decider_event_dict["logged_in"], IS_LOGGED_IN)
        self.assertEqual(decider_event_dict["user"]["logged_in"], IS_LOGGED_IN)

        self.assertEqual(decider_event_dict["device_id"], DEVICE_ID)
        self.assertEqual(decider_event_dict["platform"]["device_id"], DEVICE_ID)
        self.assertEqual(decider_event_dict["locale"], LOCALE_CODE)
        self.assertEqual(decider_event_dict["app"]["relevant_locale"], LOCALE_CODE)
        self.assertEqual(decider_event_dict["origin_service"], ORIGIN_SERVICE)
        self.assertEqual(decider_event_dict.get("oauth_client_id"), None)
        self.assertEqual(
            decider_event_dict["cookie_created_timestamp"],
            self.mock_span.context.edge_context.user.event_fields().get("cookie_created_timestamp"),
        )
        self.assertEqual(
            decider_event_dict["user"]["cookie_created_timestamp"],
            self.mock_span.context.edge_context.user.event_fields().get("cookie_created_timestamp"),
        )
        self.assertEqual(decider_event_dict["app_name"], APP_NAME)
        self.assertEqual(decider_event_dict["app"]["name"], APP_NAME)
        self.assertEqual(decider_event_dict["app_version"], APP_VERSION)
        self.assertEqual(decider_event_dict["app"]["version"], APP_VERSION)
        self.assertEqual(decider_event_dict["build_number"], BUILD_NUMBER)
        self.assertEqual(decider_event_dict["app"]["build_number"], BUILD_NUMBER)
        self.assertEqual(decider_event_dict["canonical_url"], CANONICAL_URL)
        self.assertEqual(decider_event_dict["request"]["canonical_url"], CANONICAL_URL)

    @mock.patch("reddit_decider.experiments_client_counter.labels")
    def test_make_object_for_context_without_span(self, metric_counter_labels):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="experiments.",
                request_field_extractor=decider_field_extractor,
            )
        with self.assertLogs(logger, logging.WARN) as captured:
            # ensure no warnings are printed except for the dummy one
            # https://stackoverflow.com/a/61381576/4260179
            logger.warning("Dummy warning")

            decider = decider_ctx_factory.make_object_for_context(name="test", span=None)
            assert len(captured.records) == 1
            self.assertEqual(["WARNING:root:Dummy warning"], captured.output)

            metric_counter_labels.assert_called_once_with(
                operation="make_object_for_context",
                success="false",
                error_type="missing:'span'",
                pkg_version=mock.ANY,
            )

        self.assertIsInstance(decider, Decider)

        decider_ctx_dict = decider._decider_context.to_dict()
        self.assertEqual(decider_ctx_dict["user_id"], None)

    @mock.patch("reddit_decider.experiments_client_counter.labels")
    def test_make_object_for_context_with_span_context_as_None(self, metric_counter_labels):
        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="experiments.",
                request_field_extractor=decider_field_extractor,
            )

        mock_span = mock.MagicMock(spec=ServerSpan)
        # span is missing context

        with self.assertLogs(logger, logging.WARN) as captured:
            # ensure no warnings are printed except for the dummy one
            # https://stackoverflow.com/a/61381576/4260179
            logger.warning("Dummy warning")

            decider = decider_ctx_factory.make_object_for_context(name="test", span=mock_span)
            assert len(captured.records) == 1
            self.assertEqual(["WARNING:root:Dummy warning"], captured.output)

            metric_counter_labels.assert_called_once_with(
                operation="make_object_for_context",
                success="false",
                error_type="missing:'span.context'",
                pkg_version=mock.ANY,
            )

        self.assertIsInstance(decider, Decider)

        decider_ctx_dict = decider._decider_context.to_dict()
        self.assertEqual(decider_ctx_dict["user_id"], None)

    def test_make_object_for_context_and_decider_context_with_malformed_decider_field_extractor(
        self,
    ):
        def decider_field_extractor_with_malformed_fields(_request: RequestContext):
            return {
                "app_name": {},
                "build_number": BUILD_NUMBER,
                "canonical_url": CANONICAL_URL,
                True: "bool",
                None: "xyz",
            }

        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="experiments.",
                request_field_extractor=decider_field_extractor_with_malformed_fields,
            )

        with self.assertLogs() as captured:
            decider_ctx_factory.make_object_for_context(name="test", span=self.mock_span)

            assert len(captured.records) == 3

            assert any(
                "None key in request_field_extractor() dict is not of type str and is removed."
                in x.getMessage()
                for x in captured.records
            )
            assert any(
                "True key in request_field_extractor() dict is not of type str and is removed."
                in x.getMessage()
                for x in captured.records
            )
            assert any(
                "app_name: {} value in `request_field_extractor()` dict is not one of type: [None, int, float, str, bool] and is removed."
                in x.getMessage()
                for x in captured.records
            )

    @mock.patch("reddit_decider.experiments_client_counter.labels")
    def test_make_object_for_context_with_broken_decider_field_extractor_raises_exception(
        self, metric_counter_labels
    ):
        class SomeException(Exception):
            pass

        def broken_decider_field_extractor(_request: RequestContext):
            raise SomeException("bad extractor")

        with create_temp_config_file({}) as f:
            decider_ctx_factory = decider_client_from_config(
                {"experiments.path": f.name, "experiments.timeout": "2 seconds"},
                self.event_logger,
                prefix="experiments.",
                request_field_extractor=broken_decider_field_extractor,
            )

        with self.assertRaises(SomeException) as e:
            decider_ctx_factory.make_object_for_context(name="test", span=self.mock_span)

        self.assertEqual(
            str(e.exception),
            "bad extractor",
        )

        metric_counter_labels.assert_called_once_with(
            operation="make_object_for_context",
            success="false",
            error_type="request_field_extractor",
            pkg_version=mock.ANY,
        )


# Todo: test DeciderClient()
# @mock.patch("reddit_decider.FileWatcher")
# class DeciderClientTests(unittest.TestCase):


class TestDeciderGetVariantAndExpose(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.event_logger = mock.Mock(spec=DebugLogger)
        self.mock_span = mock.MagicMock(spec=ServerSpan)
        self.mock_span.context = None
        self.minimal_decider_context = DeciderContext()
        self.exp_base_config = {
            "exp_1": {
                "id": 1,
                "name": "exp_1",
                "enabled": True,
                "version": "2",
                "type": "range_variant",
                "emit_event": True,
                "start_ts": 37173982,
                "stop_ts": 2147483648,
                "owner": "",
                "experiment": {
                    "variants": [
                        {"range_start": 0.0, "range_end": 0.2, "name": "control_1"},
                        {"range_start": 0.2, "range_end": 0.4, "name": "control_2"},
                        {"range_start": 0.4, "range_end": 0.6, "name": "variant_2"},
                        {"range_start": 0.6, "range_end": 0.8, "name": "variant_3"},
                        {"range_start": 0.8, "range_end": 1.0, "name": "variant_4"},
                    ],
                    "experiment_version": 2,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            }
        }

        self.parent_hg_config = {
            "hg": {
                "enabled": True,
                "version": "5",
                "type": "range_variant",
                "emit_event": True,
                "experiment": {
                    "variants": [
                        {"name": "holdout", "size": 1.0, "range_end": 1.0, "range_start": 0.0},
                        {"name": "control_1", "size": 0.0, "range_end": 0.0, "range_start": 0.0},
                    ],
                    "experiment_version": 5,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
                "start_ts": 0,
                "stop_ts": 9668199193,
                "id": 2,
                "name": "hg",
                "owner": "",
                "value": "range_variant",
            }
        }

        self.additional_two_exp = {
            "e1": {
                "enabled": True,
                "version": "4",
                "type": "range_variant",
                "owner": "",
                "emit_event": True,
                "experiment": {
                    "variants": [
                        {"name": "e1treat", "size": 1.0, "range_end": 1.0, "range_start": 0.0},
                        {"name": "control_1", "size": 0.0, "range_end": 0.0, "range_start": 0.0},
                    ],
                    "experiment_version": 4,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                },
                "start_ts": 0,
                "stop_ts": 9668199193,
                "id": 6,
                "name": "e1",
            },
            "e2": {
                "enabled": True,
                "version": "5",
                "type": "range_variant",
                "owner": "",
                "emit_event": True,
                "experiment": {
                    "variants": [
                        {"name": "e2treat", "size": 1.0, "range_end": 1.0, "range_start": 0.0},
                        {"name": "control_1", "size": 0.0, "range_end": 0.0, "range_start": 0.0},
                    ],
                    "experiment_version": 5,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                },
                "start_ts": 0,
                "stop_ts": 9668199193,
                "id": 7,
                "name": "e2",
            },
        }

        self.dc = DeciderContext(
            user_id=USER_ID,
            logged_in=IS_LOGGED_IN,
            country_code=COUNTRY_CODE,
            locale=LOCALE_CODE,
            origin_service=ORIGIN_SERVICE,
            user_is_employee=True,
            device_id=DEVICE_ID,
            oauth_client_id=AUTH_CLIENT_ID,
            cookie_created_timestamp=COOKIE_CREATED_TIMESTAMP,
            loid_created_timestamp=LOID_CREATED_TIMESTAMP,
            extracted_fields=decider_field_extractor(_request=None),
        )

    def assert_exposure_event_fields(
        self,
        experiment_name: str,
        variant: str,
        event_fields: dict,
        bucket_val: str = "user_id",
        identifier: str = USER_ID,
    ):
        self.assertEqual(event_fields["variant"], variant)
        self.assertEqual(event_fields[bucket_val], identifier)
        self.assertEqual(event_fields["logged_in"], IS_LOGGED_IN)
        self.assertEqual(event_fields["app_name"], APP_NAME)
        self.assertEqual(event_fields["build_number"], BUILD_NUMBER)
        self.assertEqual(event_fields["app_version"], APP_VERSION)
        self.assertEqual(event_fields["canonical_url"], CANONICAL_URL)
        self.assertEqual(event_fields["cookie_created_timestamp"], COOKIE_CREATED_TIMESTAMP)
        self.assertEqual(event_fields["event_type"], EventType.EXPOSE)
        self.assertNotEqual(event_fields["span"], None)

        cfg = self.exp_base_config[experiment_name]
        self.assertEqual(getattr(event_fields["experiment"], "id"), cfg["id"])
        self.assertEqual(getattr(event_fields["experiment"], "name"), cfg["name"])
        self.assertEqual(getattr(event_fields["experiment"], "owner"), None)
        self.assertEqual(getattr(event_fields["experiment"], "version"), cfg["version"])
        self.assertEqual(getattr(event_fields["experiment"], "bucket_val"), bucket_val)

    def assert_minimal_exposure_event_fields(
        self,
        experiment_name: str,
        variant: str,
        event_fields: dict,
        bucket_val: str = "user_id",
        identifier: str = USER_ID,
    ):
        self.assertEqual(event_fields["variant"], variant)
        self.assertEqual(event_fields[bucket_val], identifier)
        self.assertEqual(event_fields["event_type"], EventType.EXPOSE)
        self.assertNotEqual(event_fields["span"], None)

        cfg = self.exp_base_config[experiment_name]
        self.assertEqual(getattr(event_fields["experiment"], "id"), cfg["id"])
        self.assertEqual(getattr(event_fields["experiment"], "name"), cfg["name"])
        self.assertEqual(getattr(event_fields["experiment"], "owner"), None)
        self.assertEqual(getattr(event_fields["experiment"], "version"), cfg["version"])
        self.assertEqual(getattr(event_fields["experiment"], "bucket_val"), bucket_val)

    def assert_custom_field_exposure(
        self, experiment_name: str, variant: str, field: str, value: str
    ):
        self.event_logger.log.assert_called_once()
        event_fields = self.event_logger.log.call_args.kwargs
        self.assertEqual(event_fields["experiment"].name, experiment_name)
        self.assertEqual(event_fields["experiment"].bucket_val, field)
        self.assertEqual(event_fields["variant"], variant)
        self.assertIs(event_fields["span"], self.mock_span)
        self.assertEqual(event_fields["event_type"], EventType.EXPOSE)
        self.assertEqual(event_fields["inputs"][field], value)
        self.assertNotIn("self", event_fields)
        for logged_fields in (event_fields, event_fields["inputs"]):
            self.assertEqual(logged_fields["user_id"], USER_ID)
            self.assertEqual(logged_fields["custom_field"], "kept")

    def test_get_variant(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant(experiment_name="exp_1")
            self.assertEqual(variant, "variant_4")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_exposure_event_fields(
                experiment_name="exp_1", variant=variant, event_fields=event_fields
            )

    @unittest.skipUnless(
        DECIDER_SUPPORTS_PROPERTY_REGISTRY,
        "property registries require reddit-decider 1.18.1 or newer",
    )
    def test_manifest_with_property_registry_preserves_experiments(self):
        config = dict(self.exp_base_config)
        config["$properties"] = {
            "ranking_algorithm": {
                "type": "String",
                "fallback_value": "hot_v1",
                "targeted_values": [],
            }
        }

        with create_temp_config_file(config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            variant = decider.get_variant_without_expose(experiment_name="exp_1")

        self.assertEqual(variant, "variant_4")

    @unittest.skipUnless(
        DECIDER_SUPPORTS_COHORT_FIELDS,
        "cohort registries require reddit-decider 1.19.1 or newer",
    )
    def test_manifest_with_cohort_registry_preserves_experiments(self):
        config = deepcopy(self.exp_base_config)
        config["$cohort_fields"] = deepcopy(COHORT_REGISTRY)

        with create_temp_config_file(config) as f:
            self.assertIsNone(init_manifest_validator("", f.name).err())
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
            variant = decider.get_variant_without_expose(experiment_name="exp_1")

        self.assertEqual(variant, "variant_4")

    @unittest.skipUnless(
        DECIDER_SUPPORTS_COHORT_FIELDS,
        "cohort registries require reddit-decider 1.19.1 or newer",
    )
    def test_invalid_cohort_definition_reports_manifest_error(self):
        for key, value in [("group_id", ""), ("value_type", "")]:
            with self.subTest(key=key):
                config = deepcopy(self.exp_base_config)
                config["$cohort_fields"] = deepcopy(COHORT_REGISTRY)
                config["$cohort_fields"]["value"]["$cohort_power_users"][key] = value

                with create_temp_config_file(config) as f:
                    error = init_manifest_validator("", f.name).err()
                    self.assertIsNotNone(error)
                    self.assertIn("$cohort_fields", error)
                    with self.assertLogs("rust_decider", level="ERROR") as captured:
                        parsed = init_decider_parser(f)
                    self.assertIn("$cohort_fields", " ".join(captured.output))
                    decider = Decider(
                        decider_context=self.dc,
                        internal=parsed,
                        server_span=self.mock_span,
                        context_name="test",
                        event_logger=self.event_logger,
                    )
                    self.assertEqual(decider.get_variant_without_expose("exp_1"), "variant_4")

    @unittest.skipUnless(
        DECIDER_SUPPORTS_COHORT_FIELDS,
        "cohort registries require reddit-decider 1.19.1 or newer",
    )
    def test_cohort_targeting_uses_typed_context_without_mutating_input(self):
        config = deepcopy(self.exp_base_config)
        config["$cohort_fields"] = deepcopy(COHORT_REGISTRY)
        config["exp_1"]["experiment"]["targeting"] = {
            "EQ": {"field": "$cohort_power_users", "value": True}
        }

        with create_temp_config_file(config) as f:
            for membership, expected in [(True, "variant_4"), (False, None), ("true", None)]:
                with self.subTest(membership=membership):
                    fields = {"$cohort_power_users": membership}
                    ctx = DeciderContext(user_id=USER_ID, extracted_fields=fields)
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)

                    self.assertEqual(decider.get_variant_without_expose("exp_1"), expected)
                    self.assertEqual(fields, {"$cohort_power_users": membership})
                    self.assertEqual(
                        ctx.to_dict()["other_fields"]["$cohort_power_users"], membership
                    )

    @unittest.skipUnless(
        DECIDER_SUPPORTS_TARGETING_GATES,
        "targeting gates require reddit-decider 1.19.1 or newer",
    )
    def test_targeting_gate_controls_experiment(self):
        config = deepcopy(self.exp_base_config)
        config["minimum_build_gate"] = {
            "id": 2,
            "name": "minimum_build_gate",
            "owner": "",
            "enabled": True,
            "version": "1",
            "type": "targeting_gate",
            "emit_event": False,
            "start_ts": 0,
            "stop_ts": 9999999999,
            "experiment": {
                "experiment_version": 1,
                "targeting": {
                    "GE": {
                        "field": "build_number",
                        "value": 100,
                    }
                },
            },
        }
        config["exp_1"]["experiment"]["targeting"] = {
            "gate": {
                "name": "minimum_build_gate",
            }
        }

        with create_temp_config_file(config) as f:
            self.assertIsNone(init_manifest_validator("", f.name).err())

            for build_number, expected in [(100, "variant_4"), (99, None)]:
                with self.subTest(build_number=build_number):
                    ctx = DeciderContext(
                        user_id=USER_ID,
                        extracted_fields={"build_number": build_number},
                    )
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)

                    self.assertEqual(decider.get_variant_without_expose("exp_1"), expected)

    @unittest.skipUnless(
        DECIDER_SUPPORTS_REGEX,
        "regex targeting requires reddit-decider 1.19.1 or newer",
    )
    def test_regex_targeting_matches_any_pattern(self):
        config = deepcopy(self.exp_base_config)
        config["exp_1"]["experiment"]["targeting"] = {
            "REGEX": {"field": "locale", "values": ["(?i)^en-US$", "^fr-FR$"]}
        }

        with create_temp_config_file(config) as f:
            self.assertIsNone(init_manifest_validator("", f.name).err())
            for locale, expected in (
                ("en-US", "variant_4"),
                ("EN-us", "variant_4"),
                ("fr-FR", "variant_4"),
                ("FR-fr", None),
                ("de-DE", None),
                ("prefix-en-US", None),
                ("", None),
                (None, None),
            ):
                with self.subTest(locale=locale):
                    ctx = DeciderContext(user_id=USER_ID, locale=locale)
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)
                    self.assertEqual(decider.get_variant_without_expose("exp_1"), expected)
        self.event_logger.log.assert_not_called()

    @unittest.skipUnless(
        DECIDER_SUPPORTS_REGEX,
        "regex targeting requires reddit-decider 1.19.1 or newer",
    )
    def test_invalid_regex_reports_manifest_error(self):
        config = deepcopy(self.exp_base_config)
        config["exp_1"]["experiment"]["targeting"] = {"REGEX": {"field": "locale", "values": ["["]}}
        with create_temp_config_file(config) as f:
            error = init_manifest_validator("", f.name).err()
        self.assertIsNotNone(error)
        self.assertIn("REGEX", error)
        self.assertIn("exp_1", error)

    @unittest.skipUnless(
        DECIDER_SUPPORTS_PARENT,
        "parent targeting requires reddit-decider 1.19.1 or newer",
    )
    def test_parent_targeting_matches_variant_without_exposing_parent(self):
        for values, enabled, country, expected in (
            (["control", "treatment"], True, "US", "variant_4"),
            (["control"], True, "US", None),
            (["TREATMENT"], True, "US", None),
            (["treatment"], False, "US", None),
            (["treatment"], True, "CA", None),
        ):
            with self.subTest(values=values, enabled=enabled, country=country):
                self.event_logger.reset_mock()
                config = deepcopy(self.exp_base_config)
                parent = deepcopy(config["exp_1"])
                # PARENT references the manifest key, even if metadata uses another name.
                parent.update(id=2, name="parent_metadata_name", enabled=enabled)
                parent["experiment"].update(
                    targeting={"EQ": {"field": "country_code", "value": "US"}},
                    variants=[{"name": "treatment", "range_start": 0.0, "range_end": 1.0}],
                )
                config["parent_manifest_key"] = parent
                config["exp_1"]["experiment"]["targeting"] = {
                    "PARENT": {"field": "parent_manifest_key", "values": values}
                }
                ctx = DeciderContext(
                    user_id=USER_ID,
                    country_code=country,
                    logged_in=IS_LOGGED_IN,
                    cookie_created_timestamp=COOKIE_CREATED_TIMESTAMP,
                    extracted_fields=decider_field_extractor(None),
                )
                with create_temp_config_file(config) as f:
                    self.assertIsNone(init_manifest_validator("", f.name).err())
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)
                    self.assertEqual(decider.get_variant("exp_1"), expected)

                if expected is None:
                    self.event_logger.log.assert_not_called()
                else:
                    self.event_logger.log.assert_called_once()
                    self.assert_exposure_event_fields(
                        experiment_name="exp_1",
                        variant=expected,
                        event_fields=self.event_logger.log.call_args[1],
                    )

    @unittest.skipUnless(
        DECIDER_SUPPORTS_PARENT,
        "parent targeting requires reddit-decider 1.19.1 or newer",
    )
    def test_missing_parent_does_not_match_even_under_not(self):
        parent = {"PARENT": {"field": "missing_parent", "values": ["treatment"]}}
        for targeting in (parent, {"NOT": parent}):
            with self.subTest(targeting=targeting):
                config = deepcopy(self.exp_base_config)
                config["exp_1"]["experiment"]["targeting"] = targeting
                with create_temp_config_file(config) as f:
                    self.assertIsNone(init_manifest_validator("", f.name).err())
                    decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
                    self.assertIsNone(decider.get_variant("exp_1"))
        self.event_logger.log.assert_not_called()

    @unittest.skipUnless(
        DECIDER_SUPPORTS_SPLIT_PERCENTAGE,
        "split percentage targeting requires reddit-decider 1.19.0b5 or newer",
    )
    def test_split_percentage_uses_each_experiments_bucket_val(self):
        split = {"SPLIT_PERCENTAGE": {"percentage": 50}}
        config = {
            "shared_split": {
                "id": 10,
                "name": "shared_split",
                "version": "1",
                "enabled": True,
                "type": "targeting_gate",
                "experiment": {"experiment_version": 1, "targeting": split},
            }
        }
        for field in ("user_id", "device_id", "rolloutKey"):
            for rule_name, rule in (
                ("direct", split),
                ("gate", {"gate": {"name": "shared_split"}}),
            ):
                name = field + "_" + rule_name
                feature = deepcopy(self.exp_base_config["exp_1"])
                feature.update(id=len(config) + 10, name=name)
                feature["experiment"].update(
                    bucket_val=field,
                    shuffle_version=len(config),
                    targeting={"ALL": [{"EQ": {"field": "country_code", "value": "US"}}, rule]},
                    variants=[{"name": "enabled", "range_start": 0.0, "range_end": 1.0}],
                )
                config[name] = feature

        with create_temp_config_file(config) as f:
            self.assertIsNone(init_manifest_validator("", f.name).err())
            parsed = init_decider_parser(f)
            # Unsalted SHA1 buckets are 247 for user_1 and 814 for user_3.
            for user, device, custom in (
                ("user_1", "user_3", "user_3"),
                ("user_3", "user_1", "user_3"),
                ("user_3", "user_3", "user_1"),
            ):
                fields = {"rolloutKey": custom, "rolloutkey": "user_1"}
                ctx = DeciderContext(
                    user_id=user, device_id=device, country_code="US", extracted_fields=fields
                )
                before = deepcopy(ctx.to_dict())
                decider = Decider(ctx, parsed, self.mock_span, "test", self.event_logger)
                for field, identifier in (
                    ("user_id", user),
                    ("device_id", device),
                    ("rolloutKey", custom),
                ):
                    for rule_name in ("direct", "gate"):
                        with self.subTest(
                            user=user, device=device, custom=custom, field=field, rule=rule_name
                        ):
                            expected = "enabled" if identifier == "user_1" else None
                            for _ in range(2):
                                self.assertEqual(
                                    decider.get_variant_without_expose(field + "_" + rule_name),
                                    expected,
                                )
                self.assertEqual(ctx.to_dict(), before)
                self.assertEqual(fields, {"rolloutKey": custom, "rolloutkey": "user_1"})
        self.event_logger.log.assert_not_called()

    @unittest.skipUnless(
        DECIDER_SUPPORTS_SPLIT_PERCENTAGE,
        "split percentage targeting requires reddit-decider 1.19.0b5 or newer",
    )
    def test_split_percentage_rounds_and_excludes_upper_boundary(self):
        # These identifiers hash to buckets 0, 499, 500, and 999 without feature salt.
        for identifier, percentage, expected in (
            ("rollout_576", 0, None),
            ("rollout_576", 0.05, "enabled"),
            ("rollout_272", 50, "enabled"),
            ("rollout_806", 50, None),
            ("rollout_806", 50.04, None),
            ("rollout_806", 50.05, "enabled"),
            ("rollout_205", 99.9, None),
            ("rollout_205", 100, "enabled"),
        ):
            with self.subTest(identifier=identifier, percentage=percentage):
                config = deepcopy(self.exp_base_config)
                config["exp_1"]["experiment"].update(
                    targeting={"SPLIT_PERCENTAGE": {"percentage": percentage}},
                    variants=[{"name": "enabled", "range_start": 0.0, "range_end": 1.0}],
                )
                with create_temp_config_file(config) as f:
                    self.assertIsNone(init_manifest_validator("", f.name).err())
                    ctx = DeciderContext(user_id=identifier)
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)
                    self.assertEqual(decider.get_variant_without_expose("exp_1"), expected)

    @unittest.skipUnless(
        DECIDER_SUPPORTS_SPLIT_PERCENTAGE,
        "split percentage targeting requires reddit-decider 1.19.0b5 or newer",
    )
    def test_split_percentage_unavailable_identifier_does_not_match_under_not(self):
        config = deepcopy(self.exp_base_config)
        config["exp_1"]["experiment"].update(
            bucket_val="rolloutKey",
            targeting={"NOT": {"SPLIT_PERCENTAGE": {"percentage": 0}}},
        )
        with create_temp_config_file(config) as f:
            self.assertIsNone(init_manifest_validator("", f.name).err())
            for fields in [{}, *({"rolloutKey": value} for value in ("", None, 123, True, [], {}))]:
                with self.subTest(fields=fields):
                    ctx = DeciderContext(user_id=USER_ID, extracted_fields=fields)
                    decider = setup_decider(f, ctx, self.mock_span, self.event_logger)
                    self.assertIsNone(decider.get_variant_without_expose("exp_1"))
        self.event_logger.log.assert_not_called()

    @unittest.skipUnless(
        DECIDER_SUPPORTS_SPLIT_PERCENTAGE,
        "split percentage targeting requires reddit-decider 1.19.0b5 or newer",
    )
    def test_split_percentage_rejects_explicit_field(self):
        config = deepcopy(self.exp_base_config)
        config["exp_1"]["experiment"]["targeting"] = {
            "SPLIT_PERCENTAGE": {"field": "user_id", "percentage": 50}
        }
        with create_temp_config_file(config) as f:
            error = init_manifest_validator("", f.name).err()
        self.assertIsNotNone(error)
        self.assertIn("SPLIT_PERCENTAGE", error)

    def test_none_returned_on_get_variant_call_with_bad_id(self):
        config = {
            "test": {
                "id": "1",
                "name": "test",
                "owner": "",
                "type": "r2",
                "version": "1",
                "start_ts": 0,
                "stop_ts": 0,
                "experiment": {
                    "id": 1,
                    "name": "test",
                    "experiment_version": 1,
                    "variants": [
                        {"range_start": 0.0, "range_end": 0.2, "name": "active"},
                        {"range_start": 0.2, "range_end": 0.4, "name": "control_1"},
                        {"range_start": 0.4, "range_end": 0.6, "name": "control_2"},
                        {"range_start": 0.6, "range_end": 0.8, "name": "variant_3"},
                    ],
                },
            }
        }
        with create_temp_config_file(config) as f:
            with self.assertLogs() as captured:
                decider = setup_decider(
                    f, self.minimal_decider_context, self.mock_span, self.event_logger
                )
                variant = decider.get_variant("test")

                self.assertEqual(variant, None)
                self.assertEqual(self.event_logger.log.call_count, 0)

                assert any(
                    'Partially loaded Decider: 1 feature(s) failed to load: {"test": ParsingError(Error("invalid type: string \\"1\\", expected u32", line: 0, column: 0))'
                    in x.getMessage()
                    for x in captured.records
                )

    def test_none_returned_on_get_variant_call_with_no_experiment_data(self):
        config = {
            "test": {
                "id": 1,
                "name": "test",
                "owner": "",
                "type": "dynamic_config",
                "version": "1",
                "start_ts": 0,
                "stop_ts": 0,
            }
        }
        with create_temp_config_file(config) as f:
            decider = setup_decider(
                f, self.minimal_decider_context, self.mock_span, self.event_logger
            )

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant("test")
            self.assertEqual(variant, None)

    def test_get_variant_calls_with_partial_data(self):
        config = {
            "test": {
                "id": 1,
                "name": "test",
                "owner": "",
                "type": "dynamic_config",
                "version": "1",
                "start_ts": 0,
                "stop_ts": 0,
            }
        }
        self.exp_base_config.update(config)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)

            # get_variant_for_identifier()
            variant = decider.get_variant_for_identifier("test", USER_ID, "user_id")
            self.assertEqual(variant, None)

            variant = decider.get_variant_for_identifier("exp_1", USER_ID, "user_id")
            self.assertEqual(variant, "variant_4")

            # get_variant()
            variant = decider.get_variant("test")
            self.assertEqual(variant, None)

            variant = decider.get_variant("exp_1")
            self.assertEqual(variant, "variant_4")

    def test_get_variant_without_expose(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_without_expose(experiment_name="exp_1")
            self.assertEqual(variant, "variant_4")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_without_expose_for_holdout_exposure(self):
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_without_expose(experiment_name="exp_1")
            # user is part of Holdout (100% bucketing), so `None` is returned
            self.assertEqual(variant, None)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_exposure_event_fields(
                experiment_name="hg", variant="holdout", event_fields=event_fields
            )

    @unittest.skipUnless(
        DECIDER_SUPPORTS_MEGS_IN_HOLDOUT_GROUPS,
        "mutex groups in holdout groups require reddit-decider 1.19.0b2 or newer",
    )
    def test_mutex_group_in_holdout_group_preserves_holdout_exposure(self):
        for holdout_variant, expected_variant in [
            ("control_1", "enabled"),
            ("holdout", None),
        ]:
            with self.subTest(holdout_variant=holdout_variant):
                holdout_group = deepcopy(self.parent_hg_config["hg"])
                holdout_group["experiment"]["variants"] = [
                    {
                        "name": holdout_variant,
                        "range_start": 0.0,
                        "range_end": 1.0,
                    }
                ]

                mutex_group = deepcopy(self.exp_base_config["exp_1"])
                mutex_group.update(
                    {
                        "id": 3,
                        "name": "meg",
                        "parent_hg_name": "hg",
                    }
                )
                mutex_group["experiment"]["variants"] = [
                    {
                        "name": "child",
                        "range_start": 0.0,
                        "range_end": 1.0,
                    }
                ]

                child = deepcopy(self.exp_base_config["exp_1"])
                child.update(
                    {
                        "id": 4,
                        "name": "child",
                        "parent_meg_name": "meg",
                    }
                )
                child["experiment"]["variants"] = [
                    {
                        "name": "enabled",
                        "range_start": 0.0,
                        "range_end": 1.0,
                    }
                ]

                config = {
                    "hg": holdout_group,
                    "meg": mutex_group,
                    "child": child,
                }
                self.event_logger.reset_mock()

                with create_temp_config_file(config) as f:
                    decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
                    variant = decider.get_variant_without_expose("child")

                self.assertEqual(variant, expected_variant)
                self.assertEqual(self.event_logger.log.call_count, 1)
                event_fields = self.event_logger.log.call_args[1]
                self.assertEqual(event_fields["experiment"].id, holdout_group["id"])
                self.assertEqual(event_fields["experiment"].name, holdout_group["name"])
                self.assertEqual(event_fields["variant"], holdout_variant)

    def test_get_variant_for_identifier_user_id(self):
        identifier = USER_ID
        bucket_val = "user_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_4")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["user_id"], identifier)

    def test_get_variant_for_identifier_canonical_url(self):
        identifier = CANONICAL_URL
        bucket_val = "canonical_url"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_3")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["canonical_url"], identifier)

    def test_get_variant_for_identifier_device_id(self):
        identifier = DEVICE_ID
        bucket_val = "device_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_3")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["device_id"], identifier)

    def test_get_variant_for_identifier_subreddit_id(self):
        identifier = SUBREDDIT_ID
        bucket_val = "subreddit_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "control_1")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["subreddit_id"], identifier)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

    def test_get_variant_for_identifier_ad_account_id(self):
        identifier = AD_ACCOUNT_ID
        bucket_val = "ad_account_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_2")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["ad_account_id"], identifier)

    def test_get_variant_for_identifier_business_id(self):
        identifier = BUSINESS_ID
        bucket_val = "business_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "control_2")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_minimal_exposure_event_fields(
                experiment_name="exp_1",
                variant=variant,
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

            # `identifier` passed to correct event field of experiment's `bucket_val` config
            self.assertEqual(event_fields["business_id"], identifier)

    def test_identifier_apis_reject_malformed_field_names(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
            for method_name in (
                "get_variant_for_identifier",
                "get_variant_for_identifier_without_expose",
                "get_all_variants_for_identifier_without_expose",
            ):
                for identifier_type in (None, 123, "", "other_fields"):
                    with self.subTest(method=method_name, identifier_type=identifier_type):
                        kwargs = {"identifier": "anything", "identifier_type": identifier_type}
                        expected = None
                        if method_name == "get_all_variants_for_identifier_without_expose":
                            expected = []
                        else:
                            kwargs["experiment_name"] = "exp_1"
                        with self.assertLogs("reddit_decider", level="WARNING"):
                            self.assertEqual(getattr(decider, method_name)(**kwargs), expected)
                        self.event_logger.log.assert_not_called()

    def test_context_fields_reject_malformed_field_names(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
            for method_name in ("get_variant", "get_variant_without_expose"):
                for name in (None, 123, "", "other_fields"):
                    with self.subTest(method=method_name, name=name):
                        method = getattr(decider, method_name)
                        with self.assertLogs("reddit_decider", level="WARNING"):
                            self.assertIsNone(method("exp_1", context_fields={name: "anything"}))
                        self.event_logger.log.assert_not_called()

    def test_custom_identifier_override_preserves_context(self):
        experiment = self.exp_base_config["exp_1"]["experiment"]
        experiment["bucket_val"] = "custom_identifier"
        experiment["variants"] = [
            {"range_start": 0.0, "range_end": 1.0, "name": "control"},
            {"range_start": 1.0, "range_end": 1.0, "name": "enabled"},
        ]
        experiment["overrides"] = [
            {"enabled": {"EQ": {"field": "custom_identifier", "values": ["matching"]}}}
        ]
        # All-variant evaluation must still filter out experiments with another bucket field.
        self.exp_base_config.update(self.additional_two_exp)
        fields = {"custom_identifier": "original"}
        context = DeciderContext(user_id=USER_ID, extracted_fields=fields)
        original_context = context.to_dict()

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, context, self.mock_span, self.event_logger)
            for method_name in (
                "get_variant_for_identifier",
                "get_variant_for_identifier_without_expose",
                "get_all_variants_for_identifier_without_expose",
            ):
                for identifier, expected in (("matching", "enabled"), ("different", "control")):
                    with self.subTest(method=method_name, identifier=identifier):
                        self.event_logger.reset_mock()
                        method = getattr(decider, method_name)
                        kwargs = {"identifier": identifier, "identifier_type": "custom_identifier"}
                        if method_name == "get_all_variants_for_identifier_without_expose":
                            variants = method(**kwargs)
                            self.assertEqual(len(variants), 1)
                            self.assertEqual(variants[0]["experimentName"], "exp_1")
                            variant = variants[0]["name"]
                        else:
                            variant = method(experiment_name="exp_1", **kwargs)
                        self.assertEqual(variant, expected)
                        if method_name == "get_variant_for_identifier":
                            self.event_logger.log.assert_called_once()
                            self.assertEqual(
                                self.event_logger.log.call_args.kwargs["custom_identifier"],
                                identifier,
                            )
                        else:
                            self.event_logger.log.assert_not_called()
                        self.assertEqual(context.to_dict(), original_context)
                        self.assertEqual(fields, {"custom_identifier": "original"})
                        self.assertEqual(decider.get_variant_without_expose("exp_1"), "control")

    def test_context_fields_override_preserves_context(self):
        experiment = self.exp_base_config["exp_1"]["experiment"]
        experiment["bucket_val"] = "custom_identifier"
        experiment["variants"] = [
            {"range_start": 0.0, "range_end": 1.0, "name": "control"},
            {"range_start": 1.0, "range_end": 1.0, "name": "enabled"},
        ]
        experiment["overrides"] = [{"enabled": {"EQ": {"field": "tier", "values": ["gold"]}}}]
        fields = {"custom_identifier": "original"}
        context = DeciderContext(user_id=USER_ID, extracted_fields=fields)
        original_context = context.to_dict()

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, context, self.mock_span, self.event_logger)
            for method_name in ("get_variant", "get_variant_without_expose"):
                for tier, expected in (("gold", "enabled"), ("silver", "control")):
                    with self.subTest(method=method_name, tier=tier):
                        self.event_logger.reset_mock()
                        context_fields = {"custom_identifier": "per_call", "tier": tier}
                        method = getattr(decider, method_name)
                        self.assertEqual(method("exp_1", context_fields=context_fields), expected)
                        if method_name == "get_variant":
                            self.event_logger.log.assert_called_once()
                            inputs = self.event_logger.log.call_args.kwargs["inputs"]
                            self.assertEqual(inputs["custom_identifier"], "per_call")
                            self.assertNotIn("tier", inputs)
                        else:
                            self.event_logger.log.assert_not_called()
                        self.assertEqual(
                            context_fields, {"custom_identifier": "per_call", "tier": tier}
                        )
                        self.assertEqual(context.to_dict(), original_context)
                        self.assertEqual(fields, {"custom_identifier": "original"})
                        self.assertEqual(decider.get_variant_without_expose("exp_1"), "control")

    def test_untyped_constructor_field_reaches_targeting(self):
        self.exp_base_config["exp_1"]["experiment"]["targeting"] = {
            "GE": {"field": "loid_created_timestamp", "value": 1500}
        }
        with create_temp_config_file(self.exp_base_config) as f:
            for timestamp, extracted_fields, expected in (
                (2000, {}, "variant_4"),
                (1000, {}, None),
                (None, {}, None),
                (2000, {"loid_created_timestamp": 1000}, None),
                (1000, {"loid_created_timestamp": 2000}, "variant_4"),
            ):
                with self.subTest(timestamp=timestamp, extracted_fields=extracted_fields):
                    context = DeciderContext(
                        user_id=USER_ID,
                        loid_created_timestamp=timestamp,
                        extracted_fields=extracted_fields,
                    )
                    decider = setup_decider(f, context, self.mock_span, self.event_logger)
                    self.assertEqual(decider.get_variant_without_expose("exp_1"), expected)

    def test_conversion_pixel_id_override(self):
        experiment = self.exp_base_config["exp_1"]["experiment"]
        experiment["bucket_val"] = "conversion_pixel_id"
        experiment["variants"] = [
            {"range_start": 0.0, "range_end": 1.0, "name": "control"},
            {"range_start": 1.0, "range_end": 1.0, "name": "enabled"},
        ]
        experiment["overrides"] = [
            {"enabled": {"EQ": {"field": "conversion_pixel_id", "values": ["t2_1"]}}}
        ]

        for method_name in (
            "get_variant_for_identifier",
            "get_variant_for_identifier_without_expose",
            "get_all_variants_for_identifier_without_expose",
        ):
            for pixel_id, expected in (("t2_1", "enabled"), ("t2_2", "control")):
                with self.subTest(method=method_name, pixel_id=pixel_id):
                    self.event_logger.reset_mock()
                    with create_temp_config_file(self.exp_base_config) as f:
                        decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
                        method = getattr(decider, method_name)
                        kwargs = {
                            "identifier": pixel_id,
                            "identifier_type": "conversion_pixel_id",
                        }
                        if method_name == "get_all_variants_for_identifier_without_expose":
                            variants = method(**kwargs)
                            self.assertEqual(len(variants), 1)
                            variant = variants[0]["name"]
                        else:
                            variant = method(experiment_name="exp_1", **kwargs)
                        self.assertEqual(variant, expected)
                        if method_name == "get_variant_for_identifier":
                            self.event_logger.log.assert_called_once()
                            self.assertEqual(
                                self.event_logger.log.call_args.kwargs["conversion_pixel_id"],
                                pixel_id,
                            )
                        else:
                            self.event_logger.log.assert_not_called()

    def test_custom_fields_named_like_logger_metadata_are_exposed(self):
        for field in ("experiment", "variant", "span", "event_type", "inputs", "self"):
            config = deepcopy(self.exp_base_config)
            config["exp_1"]["experiment"]["variants"] = [
                {"range_start": 0.0, "range_end": 1.0, "name": "enabled"}
            ]
            config["child"] = deepcopy(config["exp_1"])
            config["child"].update({"id": 3, "name": "child", "parent_hg_name": "hg"})
            config.update(deepcopy(self.parent_hg_config))
            for feature in config.values():
                feature["experiment"]["bucket_val"] = field
            fields = {field: "stored", "custom_field": "kept"}
            context = DeciderContext(user_id=USER_ID, extracted_fields=fields)
            original_context = context.to_dict()
            override = {"identifier": "override", "identifier_type": field}

            with create_temp_config_file(config) as f:
                decider = setup_decider(f, context, self.mock_span, BoundLogger(self.event_logger))
                with self.subTest(field=field, method="get_variant"):
                    self.event_logger.reset_mock()
                    self.assertEqual(decider.get_variant("exp_1"), "enabled")
                    self.assert_custom_field_exposure("exp_1", "enabled", field, "stored")
                with self.subTest(field=field, method="get_variant_for_identifier"):
                    self.event_logger.reset_mock()
                    variant = decider.get_variant_for_identifier("exp_1", **override)
                    self.assertEqual(variant, "enabled")
                    self.assert_custom_field_exposure("exp_1", "enabled", field, "override")
                with self.subTest(field=field, method="expose"):
                    self.event_logger.reset_mock()
                    decider.expose("exp_1", "enabled")
                    self.assert_custom_field_exposure("exp_1", "enabled", field, "stored")
                with self.subTest(field=field, method="get_variant_without_expose"):
                    self.event_logger.reset_mock()
                    self.assertIsNone(decider.get_variant_without_expose("child"))
                    self.assert_custom_field_exposure("hg", "holdout", field, "stored")
                with self.subTest(field=field, method="get_variant_for_identifier_without_expose"):
                    self.event_logger.reset_mock()
                    self.assertIsNone(
                        decider.get_variant_for_identifier_without_expose("child", **override)
                    )
                    self.assert_custom_field_exposure("hg", "holdout", field, "override")
                with self.subTest(
                    field=field, method="get_all_variants_for_identifier_without_expose"
                ):
                    self.event_logger.reset_mock()
                    variants = decider.get_all_variants_for_identifier_without_expose(**override)
                    self.assertEqual(
                        {v["experimentName"]: v["name"] for v in variants},
                        {"exp_1": "enabled", "hg": "holdout"},
                    )
                    self.assert_custom_field_exposure("hg", "holdout", field, "override")
            self.assertEqual(context.to_dict(), original_context)
            self.assertEqual(fields, {field: "stored", "custom_field": "kept"})

    def test_expose(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = "variant_4"
            decider.expose("exp_1", variant)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_exposure_event_fields(
                experiment_name="exp_1", variant=variant, event_fields=event_fields
            )

    def test_feature_rollout_does_not_expose(self):
        self.exp_base_config["exp_1"].update({"emit_event": False})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = "variant_4"
            decider.expose("exp_1", variant)

            # exposure not fired
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_expose_without_variant_name(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f.name, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)

            decider.expose("exp_1", None)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_user_id(self):
        identifier = USER_ID
        bucket_val = "user_id"

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_4")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_user_id_for_holdout_exposure(self):
        identifier = USER_ID
        bucket_val = "user_id"

        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            # user is part of Holdout (100% bucketing), so `None` is returned
            self.assertEqual(variant, None)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_minimal_exposure_event_fields(
                experiment_name="hg", variant="holdout", event_fields=event_fields
            )

    def test_get_variant_for_identifier_without_expose_canonical_url(self):
        identifier = CANONICAL_URL
        bucket_val = "canonical_url"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type="canonical_url"
            )
            self.assertEqual(variant, "variant_3")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_device_id(self):
        identifier = DEVICE_ID
        bucket_val = "device_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type="device_id"
            )
            self.assertEqual(variant, "variant_3")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_subreddit_id(self):
        identifier = SUBREDDIT_ID
        bucket_val = "subreddit_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "control_1")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_ad_account_id(self):
        identifier = AD_ACCOUNT_ID
        bucket_val = "ad_account_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_2")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_variant_for_identifier_without_expose_business_id(self):
        identifier = BUSINESS_ID
        bucket_val = "business_id"
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "control_2")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_without_expose(self):
        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_without_expose()

            self.assertEqual(len(variant_arr), len(self.exp_base_config))
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"),
                {"id": 1, "name": "variant_4", "version": "2", "experimentName": "exp_1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_without_expose_with_hg(self):
        # include an HG to test event still emitted for bulk call
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_without_expose()

            # "exp_1" returns variant None (due to "hg") and is excluded from the response arr
            self.assertEqual(len(variant_arr), len(self.exp_base_config) - 1)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"), None
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "hg"),
                {"id": 2, "name": "holdout", "version": "5", "experimentName": "hg"},
            )

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_exposure_event_fields(
                experiment_name="hg", variant="holdout", event_fields=event_fields
            )

    def test_get_all_variants_without_expose_ctx_missing_device_id(self):
        # no device_id in ctx
        dc = DeciderContext(user_id=USER_ID)

        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": "device_id"})
        self.exp_base_config.update(self.additional_two_exp)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)

            decision_arr = decider.get_all_variants_without_expose()

            # device_id experiment not bucketed since
            # device_id is missing in ctx
            self.assertEqual(len(decision_arr), 2)

            self.assertEqual(
                first_occurrence_of_key_in(decision_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(decision_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_for_identifier_without_expose_user_id(self):
        identifier = USER_ID
        bucket_val = "user_id"

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            self.assertEqual(len(variant_arr), len(self.exp_base_config))
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"),
                {"id": 1, "name": "variant_4", "version": "2", "experimentName": "exp_1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_for_identifier_without_expose_user_id_wrong_bucket(self):
        identifier = USER_ID
        bucket_val = "user_id"

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)
        # alter `bucket_val` on exp_1 to induce err() due to `identifier_type` mismatch
        self.exp_base_config["exp_1"]["experiment"].update({"bucket_val": "device_id"})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(
                f, self.minimal_decider_context, self.mock_span, self.event_logger
            )

            self.assertEqual(self.event_logger.log.call_count, 0)

            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            # "exp_1" returns err() (due to bucket_val/`identifier_type` mismatch) and is excluded from the response dict
            self.assertEqual(len(variant_arr), len(self.exp_base_config) - 1)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"), None
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_for_identifier_without_expose_user_id_with_hg(self):
        identifier = USER_ID
        bucket_val = "user_id"

        # include an HG to test event still emitted for bulk call
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            # "exp_1" returns variant None (due to "hg") and is excluded from the response dict
            self.assertEqual(len(variant_arr), len(self.exp_base_config) - 1)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"), None
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "hg"),
                {"id": 2, "name": "holdout", "version": "5", "experimentName": "hg"},
            )

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_minimal_exposure_event_fields(
                experiment_name="hg", variant="holdout", event_fields=event_fields
            )

    def test_get_all_variants_for_identifier_without_expose_device_id(self):
        identifier = DEVICE_ID
        bucket_val = "device_id"

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        for exp_name in self.exp_base_config.keys():
            self.exp_base_config[exp_name]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            self.assertEqual(len(variant_arr), len(self.exp_base_config))
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"),
                {"id": 1, "name": "variant_3", "version": "2", "experimentName": "exp_1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_for_identifier_without_expose_device_id_with_hg(self):
        identifier = DEVICE_ID
        bucket_val = "device_id"

        # include an HG to test event still emitted for bulk call
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        for exp_name in self.exp_base_config.keys():
            self.exp_base_config[exp_name]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            # "exp_1" returns variant None (due to "hg") and is excluded from the response dict
            self.assertEqual(len(variant_arr), len(self.exp_base_config) - 1)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"), None
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "hg"),
                {"id": 2, "name": "holdout", "version": "5", "experimentName": "hg"},
            )

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_minimal_exposure_event_fields(
                experiment_name="hg",
                variant="holdout",
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

    def test_get_all_variants_for_identifier_without_expose_canonical_url(self):
        identifier = CANONICAL_URL
        bucket_val = "canonical_url"

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        # update 2 of 3 experiments to have bucket_val: 'canonical_url'
        # so that the 3rd one is filtered out
        for exp_name in list(self.exp_base_config.keys())[0:2]:
            self.exp_base_config[exp_name]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            # non-canonical_url experiment is not included in result
            self.assertEqual(len(variant_arr), 2)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"),
                {"id": 1, "name": "variant_3", "version": "2", "experimentName": "exp_1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_get_all_variants_for_identifier_without_expose_canonical_url_with_hg(self):
        identifier = CANONICAL_URL
        bucket_val = "canonical_url"

        # include an HG to test event still emitted for bulk call
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        self.exp_base_config.update(self.parent_hg_config)

        # add 2 more experiments
        self.exp_base_config.update(self.additional_two_exp)

        for exp_name in self.exp_base_config.keys():
            self.exp_base_config[exp_name]["experiment"].update({"bucket_val": bucket_val})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant_arr = decider.get_all_variants_for_identifier_without_expose(
                identifier=identifier, identifier_type=bucket_val
            )

            # "exp_1" returns variant None (due to "hg") and is excluded from the response dict
            self.assertEqual(len(variant_arr), len(self.exp_base_config) - 1)
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "exp_1"), None
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e1"),
                {"id": 6, "name": "e1treat", "version": "4", "experimentName": "e1"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "e2"),
                {"id": 7, "name": "e2treat", "version": "5", "experimentName": "e2"},
            )
            self.assertEqual(
                first_occurrence_of_key_in(variant_arr, "experimentName", "hg"),
                {"id": 2, "name": "holdout", "version": "5", "experimentName": "hg"},
            )

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for holdout but event will fire with `variant == "holdout"` for analysis
            self.assert_minimal_exposure_event_fields(
                experiment_name="hg",
                variant="holdout",
                event_fields=event_fields,
                bucket_val=bucket_val,
                identifier=identifier,
            )

    def test_get_variant_with_exposure_kwargs(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            exp_kwargs = {"foo": "test_1", "bar": "test_2"}
            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant(experiment_name="exp_1", **exp_kwargs)
            self.assertEqual(variant, "variant_4")

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]
            self.assert_exposure_event_fields(
                experiment_name="exp_1", variant=variant, event_fields=event_fields
            )

            # additional kwargs logged
            self.assertEqual(event_fields["foo"], exp_kwargs["foo"])
            self.assertEqual(event_fields["bar"], exp_kwargs["bar"])

            self.assertEqual(event_fields["inputs"]["foo"], exp_kwargs["foo"])
            self.assertEqual(event_fields["inputs"]["bar"], exp_kwargs["bar"])

    def test_get_variant_with_disabled_exp(self):
        self.exp_base_config["exp_1"].update({"enabled": False})

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant(experiment_name="exp_1")
            self.assertEqual(variant, None)

            # exposure assertions
            self.assertEqual(self.event_logger.log.call_count, 0)

    def test_range_variant_emit_event_override(self):
        cfg = {
            "feature_rollout_100": {
                "id": 9110,
                "name": "feature_rollout_100",
                "enabled": True,
                "version": "1",
                "start_ts": 1522306800,
                "stop_ts": 32533405261,
                "owner": "",
                "type": "feature_rollout",
                "emit_event": False,
                "experiment": {
                    "variants": [
                        {"name": "enabled", "size": 1.0, "range_end": 1.0, "range_start": 0.0}
                    ],
                    "experiment_version": 1,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            },
            "measured_rollout_100": {
                "id": 9119,
                "name": "measured_rollout_100",
                "enabled": True,
                "version": "1",
                "start_ts": 1522306800,
                "stop_ts": 32533405261,
                "owner": "",
                "type": "range_variant",
                "emit_event": False,
                "measured": True,
                "experiment": {
                    "variants": [
                        {
                            "name": "enabled",
                            "size": 1.0,
                            "range_end": 1.0,
                            "range_start": 0.0,
                            "emit_event_override": True,
                        }
                    ],
                    "experiment_version": 1,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            },
        }

        with create_temp_config_file(cfg) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant(experiment_name="feature_rollout_100")
            self.assertEqual(variant, "enabled")

            # FR does NOT emit exposure
            self.assertEqual(self.event_logger.log.call_count, 0)

            # FR is NOT "measured"
            fr_cfg = decider.get_experiment(experiment_name="feature_rollout_100")
            self.assertEqual(fr_cfg.measured, False)

            variant = decider.get_variant(experiment_name="measured_rollout_100")
            self.assertEqual(variant, "enabled")

            # Measured Rollout DOES emit exposure (due to RV "emit_event_override" field)
            self.assertEqual(self.event_logger.log.call_count, 1)

            # MR IS "measured"
            mr_cfg = decider.get_experiment(experiment_name="measured_rollout_100")
            self.assertEqual(mr_cfg.measured, True)

    def test_get_experiment(self):
        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            experiment = decider.get_experiment("exp_1")

            cfg = self.exp_base_config["exp_1"]
            self.assertEqual(experiment.id, cfg["id"])
            self.assertEqual(experiment.name, cfg["name"])
            self.assertEqual(experiment.version, cfg["version"])
            self.assertEqual(experiment.bucket_val, cfg["experiment"]["bucket_val"])
            self.assertEqual(experiment.start_ts, cfg["start_ts"])
            self.assertEqual(experiment.stop_ts, cfg["stop_ts"])
            self.assertEqual(experiment.emit_event, True)

    def test_get_variant_without_expose_with_HG_as_control_1_and_child_returns_none_does_expose(
        self,
    ):
        self.exp_base_config["exp_1"].update({"parent_hg_name": "hg"})
        # force child "exp_1" to return `None`
        self.exp_base_config["exp_1"]["experiment"]["variants"] = [
            {"name": "control_1", "size": 0.0, "range_end": 0.0, "range_start": 0.0},
        ]

        self.exp_base_config.update(self.parent_hg_config)
        # force "hg" to bucket "control_1"
        self.exp_base_config["hg"]["experiment"]["variants"] = [
            {"name": "control_1", "size": 1.00, "range_end": 1.0, "range_start": 0},
            {"name": "holdout", "size": 0.00, "range_end": 0.0, "range_start": 0.00},
        ]

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_without_expose("exp_1")

            assert variant is None

            # exposure from control_1 of "hg"
            self.assertEqual(self.event_logger.log.call_count, 1)
            event_fields = self.event_logger.log.call_args[1]

            # `variant == None` for child but event will fire with `variant == "control_1"` for analysis
            self.assert_exposure_event_fields(
                experiment_name="hg", variant="control_1", event_fields=event_fields
            )

    def test_get_variant_for_okta_groups(self):
        identifier = "t2_test"
        bucket_val = "user_id"
        group_overrides = {"variant_2": {"EQ": {"field": "user_id", "values": ["$some_group_id"]}}}

        self.exp_base_config["exp_1"]["experiment"].update({"overrides": [group_overrides]})
        # reset variant for override to make sure it's not organically bucketed into it
        self.exp_base_config["exp_1"]["experiment"].update(
            {
                "variants": [
                    {"range_start": 0.0, "range_end": 0.0, "name": "variant_2"},
                ]
            }
        )

        og_cfg = {
            "$override_groups": {
                "id": 1337,
                "value": {
                    "$some_group_id": {
                        "name": "some_group_id",
                        "values": [identifier],
                        "field": "user_id",
                    }
                },
                "type": "dynamic_config",
                "version": "1",
                "enabled": False,
                "owner": "",
                "name": "$override_group",
                "value_type": "Map",
                "experiment": {"experiment_version": 1},
            },
        }
        self.exp_base_config.update(og_cfg)

        with create_temp_config_file(self.exp_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            self.assertEqual(self.event_logger.log.call_count, 0)
            variant = decider.get_variant_for_identifier_without_expose(
                experiment_name="exp_1", identifier=identifier, identifier_type=bucket_val
            )
            self.assertEqual(variant, "variant_2")

            self.dc._user_id = identifier
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)
            variant = decider.get_variant_without_expose(experiment_name="exp_1")
            self.assertEqual(variant, "variant_2")

            # no exposures should be triggered
            self.assertEqual(self.event_logger.log.call_count, 0)


class TestDeciderGetDynamicConfig(unittest.TestCase):
    def setUp(self):
        super().setUp()
        self.event_logger = mock.Mock(spec=DebugLogger)
        self.mock_span = mock.MagicMock(spec=ServerSpan)
        self.mock_span.context = None
        self.minimal_decider_context = DeciderContext()
        self.dc_base_config = {
            "dc_1": {
                "id": 1,
                "name": "dc_1",
                "enabled": True,
                "version": "2",
                "type": "dynamic_config",
                "start_ts": 37173982,
                "stop_ts": 2147483648,
                "owner": "",
                "experiment": {
                    "experiment_version": 1,
                },
            }
        }
        self.dc = DeciderContext(
            user_id=USER_ID,
            logged_in=IS_LOGGED_IN,
            country_code=COUNTRY_CODE,
            locale=LOCALE_CODE,
            origin_service=ORIGIN_SERVICE,
            user_is_employee=True,
            device_id=DEVICE_ID,
            oauth_client_id=AUTH_CLIENT_ID,
            cookie_created_timestamp=COOKIE_CREATED_TIMESTAMP,
            loid_created_timestamp=LOID_CREATED_TIMESTAMP,
        )

    def test_get_bool(self):
        self.dc_base_config["dc_1"].update({"value_type": "Boolean", "value": True})

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_bool("dc_1")
            self.assertEqual(res, True)
            res = decider.get_float("dc_1")
            self.assertEqual(res, 0.0)

    def test_get_int(self):
        self.dc_base_config["dc_1"].update({"value_type": "Integer", "value": 7})

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_int("dc_1")
            self.assertEqual(res, 7)
            res = decider.get_float("dc_1")
            self.assertEqual(res, 7.0)

    def test_get_float(self):
        self.dc_base_config["dc_1"].update({"value_type": "Float", "value": 4.20})

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_float("dc_1")
            self.assertEqual(res, 4.20)
            res = decider.get_int("dc_1")
            self.assertEqual(res, 0)

    def test_get_string(self):
        self.dc_base_config["dc_1"].update({"value_type": "Text", "value": "helloworld!"})

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_string("dc_1")
            self.assertEqual(res, "helloworld!")
            res = decider.get_int("dc_1")
            self.assertEqual(res, 0)

    def test_get_map(self):
        self.dc_base_config["dc_1"].update(
            {"value_type": "Map", "value": {"key": "value", "another_key": "another_value"}}
        )

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_map("dc_1")
            self.assertEqual(res, dict({"key": "value", "another_key": "another_value"}))
            res = decider.get_string("dc_1")
            self.assertEqual(res, "")

    def test_get_map_disabled(self):
        self.dc_base_config["dc_1"].update(
            {"value_type": "Map", "value": {"key": "value", "another_key": "another_value"}}
        )
        self.dc_base_config["dc_1"].update({"enabled": False})

        with create_temp_config_file(self.dc_base_config) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            res = decider.get_map("dc_1")
            self.assertEqual(res, None)

    def test_get_all_values(self):
        base_cfg = self.dc_base_config["dc_1"].copy()

        bool_val = True
        cfg_bool = {"dc_bool": base_cfg.copy()}
        cfg_bool["dc_bool"].update({"name": "dc_bool", "value": bool_val, "value_type": "Boolean"})

        cfg_missing_bool = {}
        cfg_missing_bool["dc_missing_bool"] = cfg_bool["dc_bool"].copy()
        cfg_missing_bool["dc_missing_bool"].update({"value": None, "name": "dc_missing_bool"})

        int_val = 99
        cfg_int = {"dc_int": base_cfg.copy()}
        cfg_int["dc_int"].update({"name": "dc_int", "value": int_val, "value_type": "Integer"})

        cfg_missing_int = {}
        cfg_missing_int["dc_missing_int"] = cfg_int["dc_int"].copy()
        cfg_missing_int["dc_missing_int"].update({"value": None, "name": "dc_missing_int"})

        float_val = 3.2
        cfg_float = {"dc_float": base_cfg.copy()}
        cfg_float["dc_float"].update(
            {"name": "dc_float", "value": float_val, "value_type": "Float"}
        )

        cfg_missing_float = {}
        cfg_missing_float["dc_missing_float"] = cfg_float["dc_float"].copy()
        cfg_missing_float["dc_missing_float"].update({"value": None, "name": "dc_missing_float"})

        string_val = "some_string"
        cfg_string = {"dc_string": base_cfg.copy()}
        cfg_string["dc_string"].update(
            {"name": "dc_string", "value": string_val, "value_type": "String"}
        )
        cfg_text = {"dc_text": base_cfg.copy()}
        cfg_text["dc_text"].update({"name": "dc_text", "value": string_val, "value_type": "Text"})

        cfg_missing_string = {}
        cfg_missing_string["dc_missing_string"] = cfg_string["dc_string"].copy()
        cfg_missing_string["dc_missing_string"].update({"value": None, "name": "dc_missing_string"})

        cfg_missing_text = {}
        cfg_missing_text["dc_missing_text"] = cfg_text["dc_text"].copy()
        cfg_missing_text["dc_missing_text"].update({"value": None, "name": "dc_missing_text"})

        map_val = {
            "v": {"nested_map": {"w": True, "x": 1, "y": "some_string", "z": 3.0}},
            "w": False,
            "x": 1,
            "y": "some_string",
            "z": 3.0,
        }
        cfg_map = {"dc_map": base_cfg.copy()}
        cfg_map["dc_map"].update({"name": "dc_map", "value": map_val, "value_type": "Map"})

        cfg_missing_map = {}
        cfg_missing_map["dc_missing_map"] = cfg_map["dc_map"].copy()
        cfg_missing_map["dc_missing_map"].update({"value": None, "name": "dc_missing_map"})

        missing_value_type_cfg = {
            "dc_missing_value_type": {
                "id": 3393,
                "value": False,
                "type": "dynamic_config",
                "version": "2",
                "enabled": True,
                "owner": "",
                "name": "dc_missing_value_type",
                "experiment": {"experiment_version": 2},
            }
        }

        experiments_cfg = {
            "genexp_0": {
                "id": 6299,
                "name": "genexp_0",
                "enabled": True,
                "owner": "",
                "version": "5",
                "emit_event": True,
                "type": "range_variant",
                "start_ts": 0,
                "stop_ts": 2147483648,
                "experiment": {
                    "variants": [
                        {"range_start": 0.0, "range_end": 0.2, "name": "control_1"},
                        {"range_start": 0.2, "range_end": 0.4, "name": "variant_2"},
                        {"range_start": 0.4, "range_end": 0.6, "name": "variant_3"},
                        {"range_start": 0.6, "range_end": 0.8, "name": "variant_4"},
                        {"range_start": 0.8, "range_end": 1.0, "name": "variant_5"},
                    ],
                    "experiment_version": 5,
                    "shuffle_version": 91,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            },
            "exp_0": {
                "id": 3248,
                "name": "exp_0",
                "enabled": True,
                "owner": "",
                "version": "2",
                "type": "range_variant",
                "emit_event": True,
                "start_ts": 37173982,
                "stop_ts": 2147483648,
                "experiment": {
                    "variants": [
                        {"range_start": 0.0, "range_end": 0.2, "name": "control_1"},
                        {"range_start": 0.2, "range_end": 0.4, "name": "control_2"},
                        {"range_start": 0.4, "range_end": 0.6, "name": "variant_2"},
                        {"range_start": 0.6, "range_end": 0.8, "name": "variant_3"},
                        {"range_start": 0.8, "range_end": 1.0, "name": "variant_4"},
                    ],
                    "experiment_version": 2,
                    "shuffle_version": 91,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            },
            "exp_1": {
                "id": 3246,
                "name": "exp_1",
                "enabled": True,
                "owner": "",
                "version": "2",
                "type": "range_variant",
                "emit_event": True,
                "start_ts": 37173982,
                "stop_ts": 2147483648,
                "experiment": {
                    "variants": [{"range_start": 0, "range_end": 0, "name": "variant_0"}],
                    "experiment_version": 2,
                    "shuffle_version": 0,
                    "bucket_val": "user_id",
                    "log_bucketing": False,
                },
            },
        }
        experiments_cfg.update(cfg_bool)
        experiments_cfg.update(cfg_int)
        experiments_cfg.update(cfg_float)
        experiments_cfg.update(cfg_string)
        experiments_cfg.update(cfg_text)
        experiments_cfg.update(cfg_map)

        # should be set to default values
        experiments_cfg.update(cfg_missing_bool)
        experiments_cfg.update(cfg_missing_int)
        experiments_cfg.update(cfg_missing_float)
        experiments_cfg.update(cfg_missing_string)
        experiments_cfg.update(cfg_missing_text)
        experiments_cfg.update(cfg_missing_map)

        # missing "value_type" field
        experiments_cfg.update(missing_value_type_cfg)

        with create_temp_config_file(experiments_cfg) as f:
            decider = setup_decider(f, self.dc, self.mock_span, self.event_logger)

            configs = decider.get_all_dynamic_configs()

            # 6 correct DCs, 6 DCs w/ values set to respective defaults
            # 1 `missing_value_type_cfg` which sets "type" to empty string
            # (3 regular experiments are excluded)
            self.assertEqual(len(configs), 13)

            # test values get set
            bool_val_res = first_occurrence_of_key_in(configs, "name", "dc_bool")
            self.assertEqual(
                bool_val_res,
                {"name": "dc_bool", "value": bool_val, "type": "boolean"},
            )

            int_val_res = first_occurrence_of_key_in(configs, "name", "dc_int")
            self.assertEqual(
                int_val_res,
                {"name": "dc_int", "value": int_val, "type": "integer"},
            )

            float_val_res = first_occurrence_of_key_in(configs, "name", "dc_float")
            self.assertEqual(
                float_val_res,
                {"name": "dc_float", "value": float_val, "type": "float"},
            )

            string_val_res = first_occurrence_of_key_in(configs, "name", "dc_string")
            self.assertEqual(
                string_val_res,
                {"name": "dc_string", "value": string_val, "type": "string"},
            )

            text_val_res = first_occurrence_of_key_in(configs, "name", "dc_text")
            self.assertEqual(
                text_val_res,
                {"name": "dc_text", "value": string_val, "type": "string"},
            )

            map_val_res = first_occurrence_of_key_in(configs, "name", "dc_map")
            self.assertEqual(
                map_val_res,
                {"name": "dc_map", "value": map_val, "type": "map"},
            )

            # test default values
            missing_bool_val_res = first_occurrence_of_key_in(configs, "name", "dc_missing_bool")
            self.assertEqual(
                missing_bool_val_res,
                {"name": "dc_missing_bool", "value": False, "type": "boolean"},
            )

            missing_int_val_res = first_occurrence_of_key_in(configs, "name", "dc_missing_int")
            self.assertEqual(
                missing_int_val_res,
                {"name": "dc_missing_int", "value": 0, "type": "integer"},
            )

            missing_float_val_res = first_occurrence_of_key_in(configs, "name", "dc_missing_float")
            self.assertEqual(
                missing_float_val_res,
                {"name": "dc_missing_float", "value": 0.0, "type": "float"},
            )

            missing_string_val_res = first_occurrence_of_key_in(
                configs, "name", "dc_missing_string"
            )
            self.assertEqual(
                missing_string_val_res,
                {"name": "dc_missing_string", "value": "", "type": "string"},
            )

            missing_text_val_res = first_occurrence_of_key_in(configs, "name", "dc_missing_text")
            self.assertEqual(
                missing_text_val_res,
                {"name": "dc_missing_text", "value": "", "type": "string"},
            )

            missing_map_val_res = first_occurrence_of_key_in(configs, "name", "dc_missing_map")
            self.assertEqual(
                missing_map_val_res,
                {"name": "dc_missing_map", "value": {}, "type": "map"},
            )

            missing_map_val_res = first_occurrence_of_key_in(
                configs, "name", "dc_missing_value_type"
            )
            self.assertEqual(
                missing_map_val_res,
                {"name": "dc_missing_value_type", "value": False, "type": "boolean"},
            )
