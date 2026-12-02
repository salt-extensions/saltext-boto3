"""
Unit tests for ``saltext.boto3.utils.boto3_launch_template``.
"""

from saltext.boto3.utils import boto3_launch_template as lt


def test_encode_user_data():
    assert lt.encode_user_data("hi") == "aGk="
    assert lt.encode_user_data(b"hi") == "aGk="
    assert lt.encode_user_data("") is None
    assert lt.encode_user_data(None) is None


def test_build_data_skips_none_and_overrides_raw():
    raw = {"KeyName": "raw", "InstanceType": "t3.small", "EbsOptimized": True}
    data = lt.build_data(instance_type="t3.medium", launch_template_data=raw)
    assert data == {"KeyName": "raw", "InstanceType": "t3.medium", "EbsOptimized": True}
    # The caller's dict isn't modified.
    assert raw["InstanceType"] == "t3.small"


def test_build_data_empty():
    assert not lt.build_data()


def test_diff_data_no_changes_with_aws_defaults():
    desired = {
        "MetadataOptions": {"HttpTokens": "required", "HttpPutResponseHopLimit": 2},
        "SecurityGroupIds": ["sg-1", "sg-2"],
    }
    current = {
        "MetadataOptions": {
            "HttpTokens": "required",
            "HttpPutResponseHopLimit": "2",
            "HttpEndpoint": "enabled",
        },
        "SecurityGroupIds": ["sg-2", "sg-1"],
    }
    assert not lt.diff_data(desired, current)


def test_diff_data_nested_value_change():
    desired = {"MetadataOptions": {"HttpPutResponseHopLimit": 2}}
    current = {"MetadataOptions": {"HttpPutResponseHopLimit": 1}}
    assert lt.diff_data(desired, current) == {
        "MetadataOptions": {
            "old": {"HttpPutResponseHopLimit": 1},
            "new": {"HttpPutResponseHopLimit": 2},
        }
    }


def test_diff_data_added_and_removed_keys():
    assert lt.diff_data({"KeyName": "k"}, {"ImageId": "ami-1"}) == {
        "ImageId": {"old": "ami-1", "new": None},
        "KeyName": {"old": None, "new": "k"},
    }


def test_diff_data_ordered_lists():
    desired = {"BlockDeviceMappings": [{"DeviceName": "/dev/xvda"}, {"DeviceName": "/dev/xvdb"}]}
    current = {"BlockDeviceMappings": [{"DeviceName": "/dev/xvdb"}, {"DeviceName": "/dev/xvda"}]}
    assert "BlockDeviceMappings" in lt.diff_data(desired, current)
    assert "BlockDeviceMappings" in lt.diff_data(desired, {"BlockDeviceMappings": []})


def test_diff_data_bool_not_coerced():
    desired = {"BlockDeviceMappings": [{"Ebs": {"Encrypted": True}}]}
    current = {"BlockDeviceMappings": [{"Ebs": {"Encrypted": "True"}}]}
    assert lt.diff_data(desired, current)


def test_diff_data_masks_user_data():
    assert lt.diff_data({"UserData": "bmV3"}, {"UserData": "b2xk"}) == {
        "UserData": {"old": "<user data>", "new": "<changed user data>"}
    }
    assert lt.diff_data({}, {"UserData": "b2xk"}) == {
        "UserData": {"old": "<user data>", "new": None}
    }


def test_diff_data_empty_current():
    assert lt.diff_data({"KeyName": "k"}, None) == {"KeyName": {"old": None, "new": "k"}}


def test_diff_data_type_mismatch():
    assert lt.diff_data({"MetadataOptions": {"HttpTokens": "required"}}, {"MetadataOptions": "x"})
