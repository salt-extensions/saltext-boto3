"""
Unit tests for the ``boto3_asg`` state module.
"""

from unittest.mock import MagicMock

import pytest
from salt.exceptions import SaltInvocationError

from saltext.boto3.states import boto3_asg as asg_state

try:
    import botocore  # pylint: disable=unused-import

    HAS_BOTO3 = True
except ImportError:
    HAS_BOTO3 = False

pytestmark = [
    pytest.mark.skip_on_fips_enabled_platform,
    pytest.mark.skipif(HAS_BOTO3 is False, reason="botocore is required for these tests."),
]


@pytest.fixture
def configure_loader_modules():
    return {
        asg_state: {
            "__opts__": {"test": False},
            "__salt__": {},
            "__states__": {},
        }
    }


def _with_defaults(salt_map):
    salt_map.setdefault(
        "config.option",
        MagicMock(side_effect=lambda *a, **k: {} if len(a) < 2 else a[1]),
    )
    salt_map.setdefault("boto3_vpc.get_subnet_association", {"vpc_id": None})
    return salt_map


def test_virtual(mock_salt):
    with mock_salt(asg_state, {"boto3_asg.exists": True}):
        assert asg_state.__virtual__() == "boto3_asg"


def test_virtual_no_exec_module(mock_salt):
    with mock_salt(asg_state, {}):
        result = asg_state.__virtual__()
    assert result[0] is False


def test_present_create_test_mode(mock_salt):
    salt_map = _with_defaults({"boto3_asg.get_config": {}})
    with mock_salt(asg_state, salt_map, test=True):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=3,
        )
    assert result["result"] is None
    assert "set to be created" in result["comment"]


def test_present_creates_when_missing(mock_salt):
    created_asg = {
        "name": "myasg",
        "launch_config_name": "mylc",
        "min_size": 1,
        "max_size": 3,
        "availability_zones": ["us-east-1a"],
        "default_cooldown": 300,
        "health_check_type": "EC2",
        "health_check_period": 60,
        "vpc_zone_identifier": [],
        "tags": [],
        "termination_policies": ["Default"],
        "suspended_processes": [],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[{}, created_asg]),
            "boto3_asg.create": True,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=3,
        )
    assert result["result"] is True
    assert result["changes"]["old"] is None
    assert result["changes"]["new"] == created_asg


def test_present_create_failure(mock_salt):
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": {},
            "boto3_asg.create": False,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=3,
        )
    assert result["result"] is False
    assert "Failed to create" in result["comment"]


def test_present_existing_no_change(mock_salt):
    existing = {
        "name": "myasg",
        "launch_config_name": "mylc",
        "min_size": 1,
        "max_size": 3,
        "availability_zones": ["us-east-1a"],
        "default_cooldown": 300,
        "health_check_type": "EC2",
        "health_check_period": 60,
        "vpc_zone_identifier": [],
        "tags": [],
        "termination_policies": ["Default"],
        "suspended_processes": [],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    salt_map = _with_defaults({"boto3_asg.get_config": existing})
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=3,
        )
    assert result["result"] is True
    assert not result["changes"]
    assert "present" in result["comment"]


def test_present_update_test_mode(mock_salt):
    existing = {
        "name": "myasg",
        "launch_config_name": "mylc",
        "min_size": 1,
        "max_size": 3,
        "availability_zones": ["us-east-1a"],
        "termination_policies": ["Default"],
        "suspended_processes": [],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    salt_map = _with_defaults({"boto3_asg.get_config": existing})
    with mock_salt(asg_state, salt_map, test=True):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=5,
        )
    assert result["result"] is None
    assert "set to be updated" in result["comment"]
    assert result["changes"]["old"]["max_size"] == 3
    assert result["changes"]["new"]["max_size"] == 5


def test_present_update_apply(mock_salt):
    existing = {
        "name": "myasg",
        "launch_config_name": "mylc",
        "min_size": 1,
        "max_size": 3,
        "availability_zones": ["us-east-1a"],
        "termination_policies": ["Default"],
        "suspended_processes": [],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    updated = dict(existing, max_size=5)
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[existing, updated]),
            "boto3_asg.update": MagicMock(return_value=(True, "")),
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(
            name="myasg",
            launch_config_name="mylc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=5,
        )
    assert result["result"] is True
    assert result["changes"]["old"] == existing
    assert result["changes"]["new"] == updated
    assert "Updated" in result["comment"]


def test_present_update_deletes_old_lc_when_name_changes(mock_salt):
    existing = {
        "name": "myasg",
        "launch_config_name": "oldlc",
        "min_size": 1,
        "max_size": 3,
        "availability_zones": ["us-east-1a"],
        "termination_policies": ["Default"],
        "suspended_processes": [],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    updated = dict(existing, launch_config_name="newlc")
    delete_lc = MagicMock(return_value=True)
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[existing, updated]),
            "boto3_asg.update": MagicMock(return_value=(True, "")),
            "boto3_asg.delete_launch_configuration": delete_lc,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(
            name="myasg",
            launch_config_name="newlc",
            availability_zones=["us-east-1a"],
            min_size=1,
            max_size=3,
        )
    assert result["result"] is True
    assert result["changes"]["launch_config"]["deleted"] == "oldlc"
    delete_lc.assert_called_once()


def test_present_vpc_and_subnet_names_mutually_exclusive(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError):
            asg_state.present(
                name="myasg",
                launch_config_name="mylc",
                availability_zones=["us-east-1a"],
                min_size=1,
                max_size=3,
                vpc_zone_identifier=["subnet-1"],
                subnet_names=["my-subnet"],
            )


def test_absent_not_found(mock_salt):
    with mock_salt(asg_state, _with_defaults({"boto3_asg.get_config": {}})):
        result = asg_state.absent("myasg")
    assert result["result"] is True
    assert "does not exist" in result["comment"]


def test_absent_test_mode(mock_salt):
    existing = {"name": "myasg", "launch_config_name": "mylc"}
    salt_map = _with_defaults({"boto3_asg.get_config": existing})
    with mock_salt(asg_state, salt_map, test=True):
        result = asg_state.absent("myasg", remove_lc=True)
    assert result["result"] is None
    assert "set to be deleted" in result["comment"]
    assert "Launch configuration mylc" in result["comment"]


def test_absent_deletes(mock_salt):
    existing = {"name": "myasg", "launch_config_name": "mylc"}
    salt_map = _with_defaults({"boto3_asg.get_config": existing, "boto3_asg.delete": True})
    with mock_salt(asg_state, salt_map):
        result = asg_state.absent("myasg", force=True)
    assert result["result"] is True
    assert result["changes"]["old"] == existing
    assert result["changes"]["new"] is None


def test_absent_delete_failure(mock_salt):
    existing = {"name": "myasg", "launch_config_name": "mylc"}
    salt_map = _with_defaults({"boto3_asg.get_config": existing, "boto3_asg.delete": False})
    with mock_salt(asg_state, salt_map):
        result = asg_state.absent("myasg")
    assert result["result"] is False
    assert "Failed to delete" in result["comment"]


def test_absent_deletes_launch_config_when_requested(mock_salt):
    existing = {"name": "myasg", "launch_config_name": "mylc"}
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": existing,
            "boto3_asg.delete": True,
            "boto3_asg.delete_launch_configuration": True,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.absent("myasg", remove_lc=True)
    assert result["result"] is True
    assert result["changes"]["launch_config"]["deleted"] == "mylc"


# --- launch template support -------------------------------------------------


def _lt_existing(**overrides):
    existing = {
        "name": "myasg",
        "launch_config_name": None,
        "launch_template": {"name": "mylt", "id": "lt-0123", "version": "$Default"},
        "new_instances_protected_from_scale_in": True,
        "min_size": 0,
        "max_size": 5,
        "desired_capacity": 2,
        "availability_zones": ["us-east-1a"],
        "vpc_zone_identifier": ["subnet-1"],
        "termination_policies": ["Default"],
        "suspended_processes": ["AZRebalance"],
        "scaling_policies": [],
        "scheduled_actions": {},
    }
    existing.update(overrides)
    return existing


LT_ARGS = {
    "name": "myasg",
    "min_size": 0,
    "max_size": 5,
    "vpc_zone_identifier": ["subnet-1"],
    "launch_template": {"name": "mylt", "version": "$Default"},
    "new_instances_protected_from_scale_in": True,
    "suspended_processes": ["AZRebalance"],
}


def test_present_creates_with_launch_template(mock_salt):
    create = MagicMock(return_value=True)
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[{}, _lt_existing()]),
            "boto3_asg.create": create,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is True
    kwargs = create.call_args.kwargs
    assert kwargs["launch_template"] == {"name": "mylt", "version": "$Default"}
    assert kwargs["new_instances_protected_from_scale_in"] is True
    args = create.call_args.args
    assert args[1] is None  # launch_config_name
    assert args[2] is None  # availability_zones


def test_present_launch_template_in_sync(mock_salt):
    """Only the given launch template keys are compared (id may be absent); AZs and desired
    capacity aren't compared when not given."""
    update = MagicMock()
    salt_map = _with_defaults({"boto3_asg.get_config": _lt_existing(), "boto3_asg.update": update})
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is True
    assert not result["changes"]
    update.assert_not_called()


def test_present_launch_template_version_drift(mock_salt):
    existing = _lt_existing(launch_template={"name": "mylt", "id": "lt-0123", "version": "3"})
    update = MagicMock(return_value=(True, ""))
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[existing, _lt_existing()]),
            "boto3_asg.update": update,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is True
    assert update.call_args.kwargs["launch_template"] == {"name": "mylt", "version": "$Default"}


def test_present_scale_in_protection_drift_test_mode(mock_salt):
    existing = _lt_existing(new_instances_protected_from_scale_in=False)
    salt_map = _with_defaults({"boto3_asg.get_config": existing})
    with mock_salt(asg_state, salt_map, test=True):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is None
    assert result["changes"]["old"]["new_instances_protected_from_scale_in"] is False
    assert result["changes"]["new"]["new_instances_protected_from_scale_in"] is True


def test_present_switch_to_launch_template_keeps_old_launch_config(mock_salt):
    existing = _lt_existing(launch_config_name="oldlc", launch_template=None)
    delete_lc = MagicMock(return_value=True)
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(side_effect=[existing, _lt_existing()]),
            "boto3_asg.update": MagicMock(return_value=(True, "")),
            "boto3_asg.delete_launch_configuration": delete_lc,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is True
    delete_lc.assert_not_called()


def test_present_launch_config_and_template_mutually_exclusive(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="mutually exclusive"):
            asg_state.present(launch_config_name="mylc", **LT_ARGS)


def test_present_requires_launch_config_or_template(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="launch_config_name or launch_template"):
            asg_state.present(name="myasg", min_size=0, max_size=5)


def test_present_requires_min_and_max_size(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="min_size and max_size"):
            asg_state.present(name="myasg", launch_template={"name": "mylt"})


def test_present_switch_back_to_launch_config_does_not_delete_none(mock_salt):
    existing = _lt_existing()  # launch_config_name is None
    delete_lc = MagicMock(return_value=True)
    salt_map = _with_defaults(
        {
            "boto3_asg.get_config": MagicMock(
                side_effect=[
                    existing,
                    _lt_existing(launch_config_name="newlc", launch_template=None),
                ]
            ),
            "boto3_asg.update": MagicMock(return_value=(True, "")),
            "boto3_asg.delete_launch_configuration": delete_lc,
        }
    )
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(name="myasg", launch_config_name="newlc", min_size=0, max_size=5)
    assert result["result"] is True
    delete_lc.assert_not_called()


def test_present_launch_template_requires_name_or_id(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="name or an id"):
            asg_state.present(
                name="myasg", min_size=0, max_size=5, launch_template={"version": "1"}
            )


def test_present_launch_config_dict_and_template_mutually_exclusive(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="mutually exclusive"):
            asg_state.present(launch_config=[{"instance_type": "t3.micro"}], **LT_ARGS)


def test_present_integer_version_is_not_drift(mock_salt):
    existing = _lt_existing(launch_template={"name": "mylt", "id": "lt-0123", "version": "3"})
    update = MagicMock()
    salt_map = _with_defaults({"boto3_asg.get_config": existing, "boto3_asg.update": update})
    args = {**LT_ARGS, "launch_template": {"name": "mylt", "version": 3}}
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**args)
    assert not result["changes"]
    update.assert_not_called()


def test_present_launch_template_drift_test_mode_changes(mock_salt):
    existing = _lt_existing(launch_template={"name": "mylt", "id": "lt-0123", "version": "2"})
    salt_map = _with_defaults({"boto3_asg.get_config": existing})
    with mock_salt(asg_state, salt_map, test=True):
        result = asg_state.present(**LT_ARGS)
    assert result["result"] is None
    assert result["changes"]["old"]["launch_template"] == {"name": "mylt", "version": "2"}
    assert result["changes"]["new"]["launch_template"] == {"name": "mylt", "version": "$Default"}


def test_present_launch_template_json_string(mock_salt):
    salt_map = _with_defaults({"boto3_asg.get_config": _lt_existing()})
    args = {**LT_ARGS, "launch_template": '{"name": "mylt", "version": "$Default"}'}
    with mock_salt(asg_state, salt_map):
        result = asg_state.present(**args)
    assert result["result"] is True
    assert not result["changes"]


def test_present_launch_template_invalid_string(mock_salt):
    with mock_salt(asg_state, _with_defaults({})):
        with pytest.raises(SaltInvocationError, match="launch_template"):
            asg_state.present(name="myasg", min_size=0, max_size=5, launch_template="mylt")
