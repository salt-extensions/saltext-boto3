"""
EC2 Launch Template Helpers
===========================

Build and compare EC2 ``LaunchTemplateData`` for the ``boto3_ec2`` execution
and state modules, so the data a state compares is the data the module sends.

.. versionadded:: 2.1.0
"""

import base64
import copy

# Lists AWS treats as sets; compared without regard to order.
_UNORDERED_KEYS = ("SecurityGroupIds", "SecurityGroups")


def encode_user_data(data):
    """
    Base64-encode a string or bytes value for use as EC2 ``UserData``.
    Returns ``None`` for an empty value.
    """
    if not data:
        return None
    if isinstance(data, str):
        data = data.encode("utf-8")
    return base64.b64encode(data).decode("utf-8")


def build_data(
    image_id=None,
    instance_type=None,
    key_name=None,
    security_groups=None,
    user_data=None,
    block_device_mappings=None,
    metadata_options=None,
    tag_specifications=None,
    launch_template_data=None,
):
    """
    Return a ``LaunchTemplateData`` dict. ``launch_template_data`` is the base;
    explicit arguments that aren't ``None`` override its keys. ``user_data`` is
    plain text and is base64-encoded here.
    """
    data = copy.deepcopy(launch_template_data) if launch_template_data else {}
    explicit = {
        "ImageId": image_id,
        "InstanceType": instance_type,
        "KeyName": key_name,
        "SecurityGroupIds": security_groups,
        "UserData": encode_user_data(user_data),
        "BlockDeviceMappings": block_device_mappings,
        "MetadataOptions": metadata_options,
        "TagSpecifications": tag_specifications,
    }
    data.update({k: v for k, v in explicit.items() if v is not None})
    return data


def _matches(desired, current):
    """
    Return True if ``current`` satisfies ``desired``. Dicts match when every
    desired key matches, so keys AWS adds on its own don't count as drift.
    Lists match element by element, in order.
    """
    if isinstance(desired, dict):
        if not isinstance(current, dict):
            return False
        return all(k in current and _matches(v, current[k]) for k, v in desired.items())
    if isinstance(desired, list):
        if not isinstance(current, list) or len(desired) != len(current):
            return False
        return all(_matches(d, c) for d, c in zip(desired, current))
    # AWS returns some numbers as strings and vice versa (e.g. hop limits, sizes).
    if isinstance(desired, (int, float)) and not isinstance(desired, bool):
        return str(desired) == str(current)
    return desired == current


def diff_data(desired, current):
    """
    Compare a desired ``LaunchTemplateData`` dict with one returned by AWS.

    Returns a dict keyed by each top-level key that differs, with ``old`` and
    ``new`` values; empty when nothing differs. A top-level key present in
    ``current`` but not in ``desired`` is a difference, because a new version
    built from ``desired`` would drop it. Nested dicts only compare the keys
    ``desired`` sets. ``UserData`` values are replaced with a marker so the
    diff doesn't carry the whole script.
    """
    current = current or {}
    changes = {}
    for key in sorted(set(desired) | set(current)):
        new = desired.get(key)
        old = current.get(key)
        if key in desired and key in current:
            if key in _UNORDERED_KEYS and isinstance(new, list) and isinstance(old, list):
                same = sorted(map(str, new)) == sorted(map(str, old))
            else:
                same = _matches(new, old)
            if same:
                continue
        if key == "UserData":
            old = "<user data>" if old is not None else None
            new = "<changed user data>" if new is not None else None
        changes[key] = {"old": old, "new": new}
    return changes
