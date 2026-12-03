"""
Manage EC2 objects using boto3.
===============================

    Renamed from ``boto_ec2`` to ``boto3_ec2`` and updated to call the
    refactored ``boto3_ec2`` execution module.

This module provides an interface to the Elastic Compute Cloud (EC2) service
from AWS.

:depends:
  - boto3 >= 1.28.0
  - botocore >= 1.31.0

Create and destroy EC2 instances. Be aware that this interacts with Amazon's
services, and so may incur charges.

This module uses boto3, which can be installed via package, or pip.

This module accepts explicit EC2 credentials but can also utilize
IAM roles assigned to the instance through Instance Profiles. Dynamic
credentials are then automatically obtained from AWS API and no further
configuration is necessary. More Information available at:

.. code-block:: text

    http://docs.aws.amazon.com/AWSEC2/latest/UserGuide/iam-roles-for-amazon-ec2.html

If IAM roles are not used you need to specify them either in the minion's config file
or as a profile. For example, to specify them in the minion's config file:

.. code-block:: yaml

    ec2.keyid: GKTADJGHEIQSXMKKRBJ08H
    ec2.key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs

It's also possible to specify key, keyid and region via a profile, either
as a passed in dict, or as a string to pull from pillars or minion config:

.. code-block:: yaml

    myprofile:
        keyid: GKTADJGHEIQSXMKKRBJ08H
        key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs
        region: us-east-1

The below code creates a key pair:

.. code-block:: yaml

    create-key-pair:
      boto3_ec2.key_present:
        - name: mykeypair
        - save_private: /root/
        - region: eu-west-1
        - keyid: GKTADJGHEIQSXMKKRBJ08H
        - key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs

.. code-block:: yaml

    import-key-pair:
       boto3_ec2.key_present:
        - name: mykeypair
        - upload_public: 'ssh-rsa AAAA'
        - keyid: GKTADJGHEIQSXMKKRBJ08H
        - key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs

You can also use salt:// in order to define the public key.

.. code-block:: yaml

    import-key-pair:
       boto3_ec2.key_present:
        - name: mykeypair
        - upload_public: salt://mybase/public_key.pub
        - keyid: GKTADJGHEIQSXMKKRBJ08H
        - key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs

The below code deletes a key pair:

.. code-block:: yaml

    delete-key-pair:
      boto3_ec2.key_absent:
        - name: mykeypair
        - region: eu-west-1
        - keyid: GKTADJGHEIQSXMKKRBJ08H
        - key: askdjghsdfjkghWupUjasdflkdfklgjsdfjajkghs

.. versionadded:: 1.0.0
"""

import logging
from time import sleep
from time import time

import salt.utils.data
from salt.exceptions import CommandExecutionError
from salt.exceptions import SaltInvocationError
from salt.utils import dictupdate

from saltext.boto3.utils import boto3_launch_template

log = logging.getLogger(__name__)


def __virtual__():
    """
    Only load if boto is available.
    """
    if "boto3_ec2.get_key" in __salt__:
        return "boto3_ec2"
    return (False, "boto3_ec2 module could not be loaded")


def key_present(
    name,
    save_private=None,
    upload_public=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure key pair is present.

    name (string)
        Name of the key pair.

    save_private (string)
        Path to save the private key if creating a new key pair.

    upload_public (string)
        Public key to upload if importing an existing key pair.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (string)
        A dict with region, key and keyid, or a pillar key (string) that
        contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-key-present:
          boto3_ec2.key_present:
            - name: example
    """
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    exists = __salt__["boto3_ec2.get_key"](name, region, key, keyid, profile)
    log.debug("exists is %s", exists)
    if upload_public is not None and "salt://" in upload_public:
        try:
            upload_public = __salt__["cp.get_file_str"](upload_public)
        except OSError as e:
            log.debug(e)
            ret["comment"] = f"File {upload_public} not found."
            ret["result"] = False
            return ret
    if not exists:
        if __opts__["test"]:
            ret["comment"] = f"The key {name} is set to be created."
            ret["result"] = None
            return ret
        if save_private and not upload_public:
            created = __salt__["boto3_ec2.create_key"](
                name, save_private, region, key, keyid, profile
            )
            if created:
                ret["result"] = True
                ret["comment"] = f"The key {name} is created."
                ret["changes"]["new"] = created
            else:
                ret["result"] = False
                ret["comment"] = f"Could not create key {name} "
        elif not save_private and upload_public:
            imported = __salt__["boto3_ec2.import_key"](
                name, upload_public, region, key, keyid, profile
            )
            if imported:
                ret["result"] = True
                ret["comment"] = f"The key {name} is created."
                ret["changes"]["old"] = None
                ret["changes"]["new"] = imported
            else:
                ret["result"] = False
                ret["comment"] = f"Could not create key {name} "
        else:
            ret["result"] = False
            ret["comment"] = "You can either upload or download a private key "
    else:
        ret["result"] = True
        ret["comment"] = f"The key name {name} already exists"
    return ret


def key_absent(name, region=None, key=None, keyid=None, profile=None):
    """
    Deletes a key pair

    name (string)
        Name of the key pair.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (string)
        A dict with region, key and keyid, or a pillar key (string) that
        contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-key-absent:
          boto3_ec2.key_absent:
            - name: example
    """
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    exists = __salt__["boto3_ec2.get_key"](name, region, key, keyid, profile)
    if exists:
        if __opts__["test"]:
            ret["comment"] = f"The key {name} is set to be deleted."
            ret["result"] = None
            return ret
        deleted = __salt__["boto3_ec2.delete_key"](name, region, key, keyid, profile)
        log.debug("exists is %s", deleted)
        if deleted:
            ret["result"] = True
            ret["comment"] = f"The key {name} is deleted."
            ret["changes"]["old"] = name
        else:
            ret["result"] = False
            ret["comment"] = f"Could not delete key {name} "
    else:
        ret["result"] = True
        ret["comment"] = f"The key name {name} does not exist"
    return ret


def eni_present(
    name,
    subnet_id=None,
    subnet_name=None,
    private_ip_address=None,
    description=None,
    groups=None,
    source_dest_check=True,
    allocate_eip=None,
    arecords=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure the EC2 ENI exists.

    name (string)
        Name tag associated with the ENI.

    subnet_id (string)
        The VPC subnet ID the ENI will exist within.

    subnet_name (string)
        The VPC subnet name the ENI will exist within.

    private_ip_address (string)
        The private ip address to use for this ENI. If this is not specified
        AWS will automatically assign a private IP address to the ENI. Must be
        specified at creation time; will be ignored afterward.

    description (string)
        Description of the key.

    groups (list)
        A list of security groups to apply to the ENI.

    source_dest_check (bool)
        Boolean specifying whether source/destination checking is enabled on
        the ENI.

    allocate_eip (string)
        allocate and associate an EIP to the ENI. Could be 'standard' to
        allocate Elastic IP to EC2 region or 'vpc' to get it for a
        particular VPC

    arecords (list)
        A list of arecord dicts with attributes needed for the DNS add_record state.
        By default the boto3_route53.add_record state will be used, which requires: name, zone, ttl, and identifier.
        See the boto3_route53 state for information about these attributes.
        Other DNS modules can be called by specifying the provider keyword.
        By default, the private ENI IP address will be used, set 'public: True' in the arecord dict to use the ENI's public IP address

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (string)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-eni-present:
          boto3_ec2.eni_present:
            - name: example
    """
    if not salt.utils.data.exactly_one((subnet_id, subnet_name)):
        raise SaltInvocationError(
            "One (but not both) of subnet_id or subnet_name must be provided."
        )
    if not groups:
        raise SaltInvocationError("groups is a required argument.")
    if not isinstance(groups, list):
        raise SaltInvocationError("groups must be a list.")
    if not isinstance(source_dest_check, bool):
        raise SaltInvocationError("source_dest_check must be a bool.")
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    r = __salt__["boto3_ec2.get_network_interface"](
        name=name, region=region, key=key, keyid=keyid, profile=profile
    )
    if "error" in r:
        ret["result"] = False
        ret["comment"] = "Error when attempting to find eni: {}.".format(r["error"]["message"])
        return ret
    if not r["result"]:
        if __opts__["test"]:
            ret["comment"] = "ENI is set to be created."
            if allocate_eip:
                ret["comment"] = " ".join(
                    [
                        ret["comment"],
                        "An EIP is set to be allocated/assocaited to the ENI.",
                    ]
                )
            if arecords:
                ret["comment"] = " ".join([ret["comment"], "A records are set to be created."])
            ret["result"] = None
            return ret
        result_create = __salt__["boto3_ec2.create_network_interface"](
            name,
            subnet_id=subnet_id,
            subnet_name=subnet_name,
            private_ip_address=private_ip_address,
            description=description,
            groups=groups,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
        )
        if "error" in result_create:
            ret["result"] = False
            ret["comment"] = "Failed to create ENI: {}".format(result_create["error"]["message"])
            return ret
        r["result"] = result_create["result"]
        ret["comment"] = f"Created ENI {name}"
        ret["changes"]["id"] = r["result"]["id"]
    else:
        _ret = _eni_attribute(r["result"], "description", description, region, key, keyid, profile)
        ret["changes"] = dictupdate.update(ret["changes"], _ret["changes"])
        ret["comment"] = _ret["comment"]
        if not _ret["result"]:
            ret["result"] = _ret["result"]
            if ret["result"] is False:
                return ret
        _ret = _eni_groups(r["result"], groups, region, key, keyid, profile)
        ret["changes"] = dictupdate.update(ret["changes"], _ret["changes"])
        ret["comment"] = " ".join([ret["comment"], _ret["comment"]])
        if not _ret["result"]:
            ret["result"] = _ret["result"]
            if ret["result"] is False:
                return ret
    # Actions that need to occur whether creating or updating
    _ret = _eni_attribute(
        r["result"], "source_dest_check", source_dest_check, region, key, keyid, profile
    )
    ret["changes"] = dictupdate.update(ret["changes"], _ret["changes"])
    ret["comment"] = " ".join([ret["comment"], _ret["comment"]])
    if not _ret["result"]:
        ret["result"] = _ret["result"]
        return ret
    if allocate_eip:
        if "allocationId" not in r["result"]:
            if __opts__["test"]:
                ret["comment"] = " ".join(
                    [
                        ret["comment"],
                        "An EIP is set to be allocated and assocaited to the ENI.",
                    ]
                )
            else:
                domain = "vpc" if allocate_eip == "vpc" else None
                eip_alloc = __salt__["boto3_ec2.allocate_eip_address"](
                    domain=domain, region=region, key=key, keyid=keyid, profile=profile
                )
                if eip_alloc:
                    _ret = __salt__["boto3_ec2.associate_eip_address"](
                        instance_id=None,
                        instance_name=None,
                        public_ip=None,
                        allocation_id=eip_alloc["allocation_id"],
                        network_interface_id=r["result"]["id"],
                        private_ip_address=None,
                        allow_reassociation=False,
                        region=region,
                        key=key,
                        keyid=keyid,
                        profile=profile,
                    )
                    if not _ret:
                        _ret = __salt__["boto3_ec2.release_eip_address"](
                            public_ip=None,
                            allocation_id=eip_alloc["allocation_id"],
                            region=region,
                            key=key,
                            keyid=keyid,
                            profile=profile,
                        )
                        ret["result"] = False
                        msg = (
                            "Failed to assocaite the allocated EIP address with the"
                            " ENI.  The EIP {}".format(
                                "was successfully released." if _ret else "was NOT RELEASED."
                            )
                        )
                        ret["comment"] = " ".join([ret["comment"], msg])
                        return ret
                else:
                    ret["result"] = False
                    ret["comment"] = " ".join([ret["comment"], "Failed to allocate an EIP address"])
                    return ret
        else:
            ret["comment"] = " ".join(
                [ret["comment"], "An EIP is already allocated/assocaited to the ENI"]
            )
    if arecords:
        for arecord in arecords:
            if "name" not in arecord:
                msg = 'The arecord must contain a "name" property.'
                raise SaltInvocationError(msg)
            log.debug("processing arecord %s", arecord)
            _ret = None
            dns_provider = "boto3_route53"
            arecord["record_type"] = "A"
            public_ip_arecord = False
            if "public" in arecord:
                public_ip_arecord = arecord.pop("public")
            if public_ip_arecord:
                if "publicIp" in r["result"]:
                    arecord["value"] = r["result"]["publicIp"]
                elif "public_ip" in eip_alloc:
                    arecord["value"] = eip_alloc["public_ip"]
                else:
                    msg = (
                        "Unable to add an A record for the public IP address, a public"
                        " IP address does not seem to be allocated to this ENI."
                    )
                    raise CommandExecutionError(msg)
            else:
                arecord["value"] = r["result"]["private_ip_address"]
            if "provider" in arecord:
                dns_provider = arecord.pop("provider")
            if dns_provider == "boto3_route53":
                if "profile" not in arecord:
                    arecord["profile"] = profile
                if "key" not in arecord:
                    arecord["key"] = key
                if "keyid" not in arecord:
                    arecord["keyid"] = keyid
                if "region" not in arecord:
                    arecord["region"] = region
            _ret = __states__[".".join([dns_provider, "present"])](**arecord)
            log.debug("ret from dns_provider.present = %s", _ret)
            ret["changes"] = dictupdate.update(ret["changes"], _ret["changes"])
            ret["comment"] = " ".join([ret["comment"], _ret["comment"]])
            if not _ret["result"]:
                ret["result"] = _ret["result"]
                if ret["result"] is False:
                    return ret
    return ret


def _eni_attribute(metadata, attr, value, region, key, keyid, profile):
    ret = {"result": True, "comment": "", "changes": {}}
    if metadata[attr] == value:
        return ret
    if __opts__["test"]:
        ret["comment"] = f"ENI set to have {attr} updated."
        ret["result"] = None
        return ret
    result_update = __salt__["boto3_ec2.modify_network_interface_attribute"](
        network_interface_id=metadata["id"],
        attr=attr,
        value=value,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )
    if "error" in result_update:
        msg = "Failed to update ENI {0}: {1}."
        ret["result"] = False
        ret["comment"] = msg.format(attr, result_update["error"]["message"])
    else:
        ret["comment"] = f"Updated ENI {attr}."
        ret["changes"][attr] = {"old": metadata[attr], "new": value}
    return ret


def _eni_groups(metadata, groups, region, key, keyid, profile):
    ret = {"result": True, "comment": "", "changes": {}}
    group_ids = [g["id"] for g in metadata["groups"]]
    group_ids.sort()
    _groups = __salt__["boto3_secgroup.convert_to_group_ids"](
        groups,
        vpc_id=metadata["vpc_id"],
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )
    if not _groups:
        ret["comment"] = "Could not find secgroup ids for provided groups."
        ret["result"] = False
    _groups.sort()
    if group_ids == _groups:
        return ret
    if __opts__["test"]:
        ret["comment"] = "ENI set to have groups updated."
        ret["result"] = None
        return ret
    result_update = __salt__["boto3_ec2.modify_network_interface_attribute"](
        network_interface_id=metadata["id"],
        attr="groups",
        value=_groups,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )
    if "error" in result_update:
        msg = "Failed to update ENI groups: {1}."
        ret["result"] = False
        ret["comment"] = msg.format(result_update["error"]["message"])
    else:
        ret["comment"] = "Updated ENI groups."
        ret["changes"]["groups"] = {"old": group_ids, "new": _groups}
    return ret


def eni_absent(name, release_eip=False, region=None, key=None, keyid=None, profile=None):
    """
    Ensure the EC2 ENI is absent.

    name (string)
        Name tag associated with the ENI.

    release_eip (bool)
        True/False - release any EIP associated with the ENI

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (string)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-eni-absent:
          boto3_ec2.eni_absent:
            - name: example
    """
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    r = __salt__["boto3_ec2.get_network_interface"](
        name=name, region=region, key=key, keyid=keyid, profile=profile
    )
    if "error" in r:
        ret["result"] = False
        ret["comment"] = "Error when attempting to find eni: {}.".format(r["error"]["message"])
        return ret
    if not r["result"]:
        if __opts__["test"]:
            ret["comment"] = "ENI is set to be deleted."
            ret["result"] = None
            return ret
    else:
        if __opts__["test"]:
            ret["comment"] = "ENI is set to be deleted."
            if release_eip and "allocationId" in r["result"]:
                ret["comment"] = " ".join(
                    [ret["comment"], "Allocated/associated EIP is set to be released"]
                )
            ret["result"] = None
            return ret
        if "id" in r["result"]["attachment"]:
            result_detach = __salt__["boto3_ec2.detach_network_interface"](
                name=name,
                force=True,
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            )
            if "error" in result_detach:
                ret["result"] = False
                ret["comment"] = "Failed to detach ENI: {}".format(
                    result_detach["error"]["message"]
                )
                return ret
            # TODO: Ensure the detach occurs before continuing
        result_delete = __salt__["boto3_ec2.delete_network_interface"](
            name=name, region=region, key=key, keyid=keyid, profile=profile
        )
        if "error" in result_delete:
            ret["result"] = False
            ret["comment"] = "Failed to delete ENI: {}".format(result_delete["error"]["message"])
            return ret
        ret["comment"] = f"Deleted ENI {name}"
        ret["changes"]["id"] = None
        if release_eip and "allocationId" in r["result"]:
            _ret = __salt__["boto3_ec2.release_eip_address"](
                public_ip=None,
                allocation_id=r["result"]["allocationId"],
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            )
            if not _ret:
                ret["comment"] = " ".join(
                    [ret["comment"], "Failed to release EIP allocated to the ENI."]
                )
                ret["result"] = False
                return ret
            else:
                ret["comment"] = " ".join([ret["comment"], "EIP released."])
                ret["changes"]["eip released"] = True
    return ret


def snapshot_created(
    name,
    ami_name,
    instance_name,
    wait_until_available=True,
    wait_timeout_seconds=300,
    **kwargs,
):
    """
    Create a snapshot from the given instance

    name (string)
        The name of the snapshot to be created.

    ami_name (string)
        The name of the AMI to be created from the instance.

    instance_name (string)
        The name of the instance from which to create the snapshot.

    wait_until_available (bool)
        Whether to wait until the AMI is available before returning.

    wait_timeout_seconds (int)
        The maximum number of seconds to wait for the AMI to become available.

    ``**kwargs``
        Additional keyword arguments to pass to the underlying boto3_ec2 functions.

    Example:

    .. code-block:: yaml

        ensure-snapshot-created:
          boto3_ec2.snapshot_created:
            - name: example

    """
    ret = {"name": name, "result": True, "comment": "", "changes": {}}

    if not __salt__["boto3_ec2.create_image"](
        ami_name=ami_name, instance_name=instance_name, **kwargs
    ):
        ret["comment"] = f"Failed to create new AMI {ami_name}"
        ret["result"] = False
        return ret

    ret["comment"] = f"Created new AMI {ami_name}"
    ret["changes"]["new"] = {ami_name: ami_name}
    if not wait_until_available:
        return ret

    starttime = time()
    while True:
        images = __salt__["boto3_ec2.find_images"](ami_name=ami_name, return_objs=True, **kwargs)
        if images and images[0].state == "available":
            break
        if time() - starttime > wait_timeout_seconds:
            if images:
                ret["comment"] = "AMI still in state {state} after timeout".format(
                    state=images[0].state
                )
            else:
                ret["comment"] = "AMI with name {ami_name} not found after timeout.".format(
                    ami_name=ami_name
                )
            ret["result"] = False
            return ret
        sleep(5)

    return ret


def instance_present(
    name,
    instance_name=None,
    instance_id=None,
    image_id=None,
    image_name=None,
    tags=None,
    key_name=None,
    security_groups=None,
    user_data=None,
    instance_type=None,
    placement=None,
    kernel_id=None,
    ramdisk_id=None,
    vpc_id=None,
    vpc_name=None,
    monitoring_enabled=None,
    subnet_id=None,
    subnet_name=None,
    private_ip_address=None,
    block_device_map=None,
    disable_api_termination=None,
    instance_initiated_shutdown_behavior=None,
    placement_group=None,
    client_token=None,
    security_group_ids=None,
    security_group_names=None,
    additional_info=None,
    tenancy=None,
    instance_profile_arn=None,
    instance_profile_name=None,
    ebs_optimized=None,
    network_interfaces=None,
    network_interface_name=None,
    network_interface_id=None,
    attributes=None,
    target_state=None,
    public_ip=None,
    allocation_id=None,
    allocate_eip=False,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):  # pylint: disable=too-many-arguments,unused-argument
    ### TODO - implement 'target_state={running, stopped}'
    """
    Ensure an EC2 instance is running with the given attributes and state.

    name (string)
        The name of the state definition.  Recommended that this
        match the instance_name attribute (generally the FQDN of the instance).

    instance_name (string)
        The name of the instance, generally its FQDN.  Exclusive with
        'instance_id'.

    instance_id (string)
        The ID of the instance (if known).  Exclusive with
        'instance_name'.

    image_id (string)
        The ID of the AMI image to run.

    image_name (string)
        The name of the AMI image to run.

    tags (dict)
        Tags to apply to the instance.

    key_name (string)
        The name of the key pair with which to launch instances.

    security_groups (list of strings)
        The names of the EC2 classic security groups with
        which to associate instances

    user_data (string)
        The Base64-encoded MIME user data to be made available to the
        instance(s) in this reservation.

    instance_type (string)
        The EC2 instance size/type.

        .. note::
            Only certain types are compatible with HVM based AMIs.

    placement (string)
        The Availability Zone to launch the instance into.

    kernel_id (string)
        The ID of the kernel with which to launch the instances.

    ramdisk_id (string)
        The ID of the RAM disk with which to launch the instances.

    vpc_id (string)
        The ID of a VPC to attach the instance to.

    vpc_name (string)
        The name of a VPC to attach the instance to.

    monitoring_enabled (bool)
        Enable detailed CloudWatch monitoring on the instance.

    subnet_id (string)
        The ID of the subnet within which to launch the instances for
        VPC.

    subnet_name (string)
        The name of the subnet within which to launch the instances
        for VPC.

    private_ip_address (string)
        If you're using VPC, you can optionally use this parameter to
        assign the instance a specific available IP address from the subnet
        (e.g., 10.0.0.25).

    block_device_map (boto.ec2.blockdevicemapping.BlockDeviceMapping)
        A BlockDeviceMapping data structure describing the EBS volumes associated with the Image.

    disable_api_termination (bool)
        If True, the instances will be locked and will not be able to
        be terminated via the API.

    instance_initiated_shutdown_behavior (string)
        Specifies whether the instance stops or terminates on
        instance-initiated shutdown. Valid values are:

        - 'stop'
        - 'terminate'

    placement_group (string)
        If specified, this is the name of the placement group in
        which the instance(s) will be launched.

    client_token (string)
        Unique, case-sensitive identifier you provide to ensure
        idempotency of the request. Maximum 64 ASCII characters.

    security_group_ids (list of strings)
        The IDs of the VPC security groups with which to
        associate instances.

    security_group_names (list of strings)
        The names of the VPC security groups with which to
        associate instances.

    additional_info (string)
        Specifies additional information to make available to the
        instance(s).

    tenancy (string)
        The tenancy of the instance you want to launch. An instance
        with a tenancy of 'dedicated' runs on single-tenant hardware and can
        only be launched into a VPC. Valid values are: "default" or "dedicated".

        .. note::
            To use dedicated tenancy you MUST specify a VPC subnet-ID as well.

    instance_profile_arn (string)
        The Amazon resource name (ARN) of the IAM Instance Profile
        (IIP) to associate with the instances.

    instance_profile_name (string)
        The name of the IAM Instance Profile (IIP) to associate with
        the instances.

    ebs_optimized (bool)
        Whether the instance is optimized for EBS I/O. This
        optimization provides dedicated throughput to Amazon EBS and a tuned
        configuration stack to provide optimal EBS I/O performance. This
        optimization isn't available with all instance types.

    network_interfaces (boto.ec2.networkinterface.NetworkInterfaceCollection)
        A NetworkInterfaceCollection data structure containing the ENI
        specifications for the instance.

    network_interface_name (string)
        The name of Elastic Network Interface to attach

    network_interface_id (string)
        The id of Elastic Network Interface to attach

    attributes (dict)
        Instance attributes and value to be applied to the instance.
        Available options are:

        - instanceType - A valid instance type (m1.small)
        - kernel - Kernel ID (None)
        - ramdisk - Ramdisk ID (None)
        - userData - Base64 encoded String (None)
        - disableApiTermination - Boolean (true)
        - instanceInitiatedShutdownBehavior - stop|terminate
        - blockDeviceMapping - List of strings - ie: ['/dev/sda=false']
        - sourceDestCheck - Boolean (true)
        - groupSet - Set of Security Groups or IDs
        - ebsOptimized - Boolean (false)
        - sriovNetSupport - String - ie: 'simple'

    target_state (string)
        The desired target state of the instance.  Available options
        are:

        - running
        - stopped

        .. note::
            This option is currently UNIMPLEMENTED.

    public_ip (string)
        The IP of a previously allocated EIP address, which will be
        attached to the instance.  EC2 Classic instances ONLY - for VPC pass in
        an allocation_id instead.

    allocation_id (string)
        The ID of a previously allocated EIP address, which will be
        attached to the instance.  VPC instances ONLY - for Classic pass in
        a public_ip instead.

    allocate_eip (bool)
        Allocate and attach an EIP on-the-fly for this instance.

        .. note::
            you'll want to release this address when terminating the instance,
            either manually or via the 'release_eip' flag to 'instance_absent'.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-instance-present:
          boto3_ec2.instance_present:
            - name: example
    """
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    _create = False
    running_states = ("pending", "rebooting", "running", "stopping", "stopped")
    changed_attrs = {}

    if not salt.utils.data.exactly_one((image_id, image_name)):
        raise SaltInvocationError("Exactly one of image_id OR image_name must be provided.")
    if (public_ip or allocation_id or allocate_eip) and not salt.utils.data.exactly_one(
        (public_ip, allocation_id, allocate_eip)
    ):
        raise SaltInvocationError(
            "At most one of public_ip, allocation_id OR allocate_eip may be provided."
        )

    if instance_id:
        exists = __salt__["boto3_ec2.exists"](
            instance_id=instance_id,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
            in_states=running_states,
        )
        if not exists:
            _create = True
    else:
        instances = __salt__["boto3_ec2.find_instances"](
            name=instance_name if instance_name else name,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
            in_states=running_states,
        )
        if not instances:
            _create = True
        elif len(instances) > 1:
            log.debug(
                "Multiple instances matching criteria found - cannot determine a"
                " singular instance-id"
            )
            instance_id = None  # No way to know, we'll just have to bail later....
        else:
            instance_id = instances[0]

    if _create:
        if __opts__["test"]:
            ret["comment"] = f"The instance {name} is set to be created."
            ret["result"] = None
            return ret
        if image_name:
            args = {
                "ami_name": image_name,
                "region": region,
                "key": key,
                "keyid": keyid,
                "profile": profile,
            }
            image_ids = __salt__["boto3_ec2.find_images"](**args)
            if image_ids:
                image_id = image_ids[0]
            else:
                image_id = image_name
        r = __salt__["boto3_ec2.run"](
            image_id,
            instance_name if instance_name else name,
            tags=tags,
            key_name=key_name,
            security_groups=security_groups,
            user_data=user_data,
            instance_type=instance_type,
            placement=placement,
            kernel_id=kernel_id,
            ramdisk_id=ramdisk_id,
            vpc_id=vpc_id,
            vpc_name=vpc_name,
            monitoring_enabled=monitoring_enabled,
            subnet_id=subnet_id,
            subnet_name=subnet_name,
            private_ip_address=private_ip_address,
            block_device_map=block_device_map,
            disable_api_termination=disable_api_termination,
            instance_initiated_shutdown_behavior=instance_initiated_shutdown_behavior,
            placement_group=placement_group,
            client_token=client_token,
            security_group_ids=security_group_ids,
            security_group_names=security_group_names,
            additional_info=additional_info,
            tenancy=tenancy,
            instance_profile_arn=instance_profile_arn,
            instance_profile_name=instance_profile_name,
            ebs_optimized=ebs_optimized,
            network_interfaces=network_interfaces,
            network_interface_name=network_interface_name,
            network_interface_id=network_interface_id,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
        )
        if not r or "instance_id" not in r:
            ret["result"] = False
            ret["comment"] = "Failed to create instance {}.".format(
                instance_name if instance_name else name
            )
            return ret

        instance_id = r["instance_id"]
        ret["changes"] = {"old": {}, "new": {}}
        ret["changes"]["old"]["instance_id"] = None
        ret["changes"]["new"]["instance_id"] = instance_id

        # To avoid issues we only allocate new EIPs at instance creation.
        # This might miss situations where an instance is initially created
        # created without and one is added later, but the alternative is the
        # risk of EIPs allocated at every state run.
        if allocate_eip:
            if __opts__["test"]:
                ret["comment"] = "New EIP would be allocated."
                ret["result"] = None
                return ret
            domain = "vpc" if vpc_id or vpc_name else None
            r = __salt__["boto3_ec2.allocate_eip_address"](
                domain=domain, region=region, key=key, keyid=keyid, profile=profile
            )
            if not r:
                ret["result"] = False
                ret["comment"] = "Failed to allocate new EIP."
                return ret
            allocation_id = r["allocation_id"]
            log.info("New EIP with address %s allocated.", r["public_ip"])
        else:
            log.info("EIP not requested.")

    if public_ip or allocation_id:
        # This can take a bit to show up, give it a chance to...
        tries = 10
        secs = 3
        for t in range(tries):
            r = __salt__["boto3_ec2.get_eip_address_info"](
                addresses=public_ip,
                allocation_ids=allocation_id,
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            )
            if r:
                break
            log.info(
                "Waiting up to %s secs for new EIP %s to become available",
                tries * secs,
                public_ip or allocation_id,
            )
            time.sleep(secs)
        if not r:
            ret["result"] = False
            ret["comment"] = f"Failed to lookup EIP {public_ip or allocation_id}."
            return ret
        ip = r[0]["public_ip"]
        if r[0].get("instance_id"):
            if r[0]["instance_id"] != instance_id:
                ret["result"] = False
                ret["comment"] = "EIP {} is already associated with instance {}.".format(
                    public_ip if public_ip else allocation_id, r[0]["instance_id"]
                )
                return ret
        else:
            if __opts__["test"]:
                ret["comment"] = f"Instance {name} to be updated."
                ret["result"] = None
                return ret
            r = __salt__["boto3_ec2.associate_eip_address"](
                instance_id=instance_id,
                public_ip=public_ip,
                allocation_id=allocation_id,
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            )
            if r:
                if "new" not in ret["changes"]:
                    ret["changes"]["new"] = {}
                ret["changes"]["new"]["public_ip"] = ip
            else:
                ret["result"] = False
                ret["comment"] = "Failed to attach EIP to instance {}.".format(
                    instance_name if instance_name else name
                )
                return ret

    if attributes:
        for k, v in attributes.items():
            curr = __salt__["boto3_ec2.get_attribute"](
                k,
                instance_id=instance_id,
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            )
            curr = {} if not isinstance(curr, dict) else curr
            if curr.get(k) == v:
                continue
            if __opts__["test"]:
                changed_attrs[k] = (
                    "The instance attribute {} is set to be changed from '{}' to"
                    " '{}'.".format(k, curr.get(k), v)
                )
                continue
            try:
                r = __salt__["boto3_ec2.set_attribute"](
                    attribute=k,
                    attribute_value=v,
                    instance_id=instance_id,
                    region=region,
                    key=key,
                    keyid=keyid,
                    profile=profile,
                )
            except SaltInvocationError:
                ret["result"] = False
                ret["comment"] = "Failed to set attribute {} to {} on instance {}.".format(
                    k, v, instance_name
                )
                return ret
            ret["changes"] = ret["changes"] if ret["changes"] else {"old": {}, "new": {}}
            ret["changes"]["old"][k] = curr.get(k)
            ret["changes"]["new"][k] = v

    if __opts__["test"]:
        if changed_attrs:
            ret["changes"]["new"] = changed_attrs
            ret["result"] = None
        else:
            ret["comment"] = "Instance {} is in the correct state".format(
                instance_name if instance_name else name
            )
            ret["result"] = True

    if tags and instance_id is not None:
        tags = dict(tags)
        curr_tags = dict(
            __salt__["boto3_ec2.get_all_tags"](
                filters={"resource-id": instance_id},
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
            ).get(instance_id, {})
        )
        current = set(curr_tags.keys())
        desired = set(tags.keys())
        remove = list(
            current - desired
        )  # Boto explicitly requires a list here and can't cope with a set...
        add = {t: tags[t] for t in desired - current}
        replace = {t: tags[t] for t in tags if tags.get(t) != curr_tags.get(t)}
        # Tag keys are unique despite the bizarre semantics uses which make it LOOK like they could be duplicative.
        add.update(replace)
        if add or remove:
            if __opts__["test"]:
                ret["changes"]["old"] = ret["changes"]["old"] if "old" in ret["changes"] else {}
                ret["changes"]["new"] = ret["changes"]["new"] if "new" in ret["changes"] else {}
                ret["changes"]["old"]["tags"] = curr_tags
                ret["changes"]["new"]["tags"] = tags
                ret["comment"] += "  Tags would be updated on instance {}.".format(
                    instance_name if instance_name else name
                )
            else:
                if remove:
                    if not __salt__["boto3_ec2.delete_tags"](
                        resource_ids=instance_id,
                        tags=remove,
                        region=region,
                        key=key,
                        keyid=keyid,
                        profile=profile,
                    ):
                        msg = "Error while deleting tags on instance {}".format(
                            instance_name if instance_name else name
                        )
                        log.error(msg)
                        ret["comment"] += "  " + msg
                        ret["result"] = False
                        return ret
                if add:
                    if not __salt__["boto3_ec2.create_tags"](
                        resource_ids=instance_id,
                        tags=add,
                        region=region,
                        key=key,
                        keyid=keyid,
                        profile=profile,
                    ):
                        msg = "Error while creating tags on instance {}".format(
                            instance_name if instance_name else name
                        )
                        log.error(msg)
                        ret["comment"] += "  " + msg
                        ret["result"] = False
                        return ret
                ret["changes"]["old"] = ret["changes"]["old"] if "old" in ret["changes"] else {}
                ret["changes"]["new"] = ret["changes"]["new"] if "new" in ret["changes"] else {}
                ret["changes"]["old"]["tags"] = curr_tags
                ret["changes"]["new"]["tags"] = tags

    return ret


def instance_absent(
    name,
    instance_name=None,
    instance_id=None,
    release_eip=False,
    region=None,
    key=None,
    keyid=None,
    profile=None,
    filters=None,
):
    """
    Ensure an EC2 instance does not exist (is stopped and removed).

    name (string)
        The name of the state definition.

    instance_name (string)
        The name of the instance.

    instance_id (string)
        The ID of the instance.

    release_eip (bool)
        Release any associated EIPs during termination.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    filters (dict)
        A dict of additional filters to use in matching the instance to
        delete.

    Example:

    .. code-block:: yaml

        my_instance:
          boto3_ec2.instance_absent:
            instance_name: my_instance
    """
    ### TODO - Implement 'force' option??  Would automagically turn off
    ###        'disableApiTermination', as needed, before trying to delete.
    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    running_states = ("pending", "rebooting", "running", "stopping", "stopped")

    if not instance_id:
        try:
            instance_id = __salt__["boto3_ec2.get_id"](
                name=instance_name if instance_name else name,
                region=region,
                key=key,
                keyid=keyid,
                profile=profile,
                in_states=running_states,
                filters=filters,
            )
        except CommandExecutionError:
            ret["result"] = None
            ret["comment"] = "Couldn't determine current status of instance {}.".format(
                instance_name or name
            )
            return ret

    instances = __salt__["boto3_ec2.find_instances"](
        instance_id=instance_id,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
        return_objs=True,
        filters=filters,
    )
    if not instances:
        ret["result"] = True
        ret["comment"] = f"Instance {instance_id} is already gone."
        return ret
    instance = instances[0]

    ### Honor 'disableApiTermination' - if you want to override it, first use set_attribute() to turn it off
    no_can_do = __salt__["boto3_ec2.get_attribute"](
        "disableApiTermination",
        instance_id=instance_id,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )
    if no_can_do.get("disableApiTermination") is True:
        ret["result"] = False
        ret["comment"] = f"Termination of instance {instance_id} via the API is disabled."
        return ret

    if __opts__["test"]:
        ret["comment"] = f"The instance {name} is set to be deleted."
        ret["result"] = None
        return ret

    r = __salt__["boto3_ec2.terminate"](
        instance_id=instance_id,
        name=instance_name,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )
    if not r:
        ret["result"] = False
        ret["comment"] = f"Failed to terminate instance {instance_id}."
        return ret

    ret["changes"]["old"] = {"instance_id": instance_id}
    ret["changes"]["new"] = None

    if release_eip:
        ip = getattr(instance, "ip_address", None)
        if ip:
            base_args = {
                "region": region,
                "key": key,
                "keyid": keyid,
                "profile": profile,
            }
            public_ip = None
            alloc_id = None
            assoc_id = None
            if instance.get("VpcId"):
                r = __salt__["boto3_ec2.get_eip_address_info"](addresses=ip, **base_args)
                if r and "allocation_id" in r[0]:
                    alloc_id = r[0]["allocation_id"]
                    assoc_id = r[0].get("association_id")
                else:
                    # I /believe/ this situation is impossible but let's hedge our bets...
                    ret["result"] = False
                    ret["comment"] = f"Can't determine AllocationId for address {ip}."
                    return ret
            else:
                public_ip = instance.get("PublicIpAddress")

            if assoc_id:
                # Race here - sometimes the terminate above will already have dropped this
                if not __salt__["boto3_ec2.disassociate_eip_address"](
                    association_id=assoc_id, **base_args
                ):
                    log.warning("Failed to disassociate EIP %s.", ip)

            if __salt__["boto3_ec2.release_eip_address"](
                allocation_id=alloc_id, public_ip=public_ip, **base_args
            ):
                log.info("Released EIP address %s", public_ip or r[0]["public_ip"])
                ret["changes"]["old"]["public_ip"] = public_ip or r[0]["public_ip"]
            else:
                ret["result"] = False
                ret["comment"] = f"Failed to release EIP {ip}."
                return ret

    return ret


def volume_absent(
    name,
    volume_name=None,
    volume_id=None,
    instance_name=None,
    instance_id=None,
    device=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure the EC2 volume is detached and absent.

    name (string)
        State definition name.

    volume_name (string)
        Name tag associated with the volume.  For safety, if this matches more than
        one volume, the state will refuse to apply.

    volume_id (string)
        Resource ID of the volume.

    instance_name (string)
        Only remove volume if it is attached to instance with this Name tag.
        Exclusive with 'instance_id'.  Requires 'device'.

    instance_id (string)
        Only remove volume if it is attached to this instance.
        Exclusive with 'instance_name'.  Requires 'device'.

    device (string)
        Match by device rather than ID.  Requires one of 'instance_name' or
        'instance_id'.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-volume-absent:
          boto3_ec2.volume_absent:
            - name: example
    """

    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    filters = {}
    running_states = ("pending", "rebooting", "running", "stopping", "stopped")

    if not salt.utils.data.exactly_one((volume_name, volume_id, instance_name, instance_id)):
        raise SaltInvocationError(
            "Exactly one of 'volume_name', 'volume_id', "
            "'instance_name', or 'instance_id' must be provided."
        )
    if (instance_name or instance_id) and not device:
        raise SaltInvocationError(
            "Parameter 'device' is required when either "
            "'instance_name' or 'instance_id' is specified."
        )
    if volume_id:
        filters.update({"volume-id": volume_id})
    if volume_name:
        filters.update({"tag:Name": volume_name})
    if instance_name:
        instance_id = __salt__["boto3_ec2.get_id"](
            name=instance_name,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
            in_states=running_states,
        )
        if not instance_id:
            ret["comment"] = (
                "Instance with Name {} not found.  Assuming "
                "associated volumes gone.".format(instance_name)
            )
            return ret
    if instance_id:
        filters.update({"attachment.instance-id": instance_id})
    if device:
        filters.update({"attachment.device": device})

    args = {"region": region, "key": key, "keyid": keyid, "profile": profile}

    vols = __salt__["boto3_ec2.get_all_volumes"](filters=filters, **args)
    if len(vols) < 1:
        ret["comment"] = "Volume matching criteria not found, assuming already absent"
        return ret
    if len(vols) > 1:
        msg = f"More than one volume matched criteria, can't continue in state {name}"
        log.error(msg)
        ret["comment"] = msg
        ret["result"] = False
        return ret
    vol = vols[0]
    log.info("Matched Volume ID %s", vol)

    if __opts__["test"]:
        ret["comment"] = f"The volume {vol} is set to be deleted."
        ret["result"] = None
        return ret
    if __salt__["boto3_ec2.delete_volume"](volume_id=vol, force=True, **args):
        ret["comment"] = f"Volume {vol} deleted."
        ret["changes"] = {"old": {"volume_id": vol}, "new": {"volume_id": None}}
    else:
        ret["comment"] = f"Error deleting volume {vol}."
        ret["result"] = False
    return ret


def volumes_tagged(
    name, tag_maps, authoritative=False, region=None, key=None, keyid=None, profile=None
):
    """
    Ensure EC2 volume(s) matching the given filters have the defined tags.

    name (string)
        State definition name.

    tag_maps (list)
        List of dicts of filters and tags, where 'filters' is a dict suitable for passing
        to the 'filters' argument of boto3_ec2.get_all_volumes(), and 'tags' is a dict of
        tags to be set on volumes as matched by the given filters.  The filter syntax is
        extended to permit passing either a list of volume_ids or an instance_name (with
        instance_name being the Name tag of the instance to which the desired volumes are
        mapped).  Each mapping in the list is applied separately, so multiple sets of
        volumes can be all tagged differently with one call to this function.

    YAML example fragment:

    .. code-block:: yaml

        - filters:
            attachment.instance_id: i-abcdef12
          tags:
            Name: dev-int-abcdef12.aws-foo.com
        - filters:
            attachment.device: /dev/sdf
          tags:
            ManagedSnapshots: true
            BillingGroup: bubba.hotep@aws-foo.com
        - filters:
            instance_name: prd-foo-01.aws-foo.com
          tags:
            Name: prd-foo-01.aws-foo.com
            BillingGroup: infra-team@aws-foo.com
        - filters:
            volume_ids: [ vol-12345689, vol-abcdef12 ]
          tags:
            BillingGroup: infra-team@aws-foo.com

    authoritative (bool)
        Should un-declared tags currently set on matched volumes be deleted?  Boolean.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        my_volume:
          boto3_ec2.volume_present:
            - volume_name: my-volume
            - size: 10
            - region: us-east-1
    """

    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    args = {
        "tag_maps": tag_maps,
        "authoritative": authoritative,
        "region": region,
        "key": key,
        "keyid": keyid,
        "profile": profile,
    }

    if __opts__["test"]:
        args["dry_run"] = True
        r = __salt__["boto3_ec2.set_volumes_tags"](**args)
        if r["success"]:
            if r.get("changes"):
                ret["comment"] = "Tags would be updated."
                ret["changes"] = r["changes"]
                ret["result"] = None
        else:
            ret["comment"] = "Error validating requested volume tags."
            ret["result"] = False
        return ret
    r = __salt__["boto3_ec2.set_volumes_tags"](**args)
    if r["success"]:
        if r.get("changes"):
            ret["comment"] = "Tags applied."
            ret["changes"] = r["changes"]
    else:
        ret["comment"] = "Error updating requested volume tags."
        ret["result"] = False
    return ret


def volume_present(
    name,
    volume_name=None,
    volume_id=None,
    instance_name=None,
    instance_id=None,
    device=None,
    size=None,
    snapshot_id=None,
    volume_type=None,
    iops=None,
    encrypted=False,
    kms_key_id=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure the EC2 volume is present and attached.

    name (string)
        State definition name.

    volume_name (string)
        The Name tag value for the volume. If no volume with that matching name tag is found,
        a new volume will be created. If multiple volumes are matched, the state will fail.

    volume_id (string)
        Resource ID of the volume. Exclusive with 'volume_name'.

    instance_name (string)
        Attach volume to instance with this Name tag.
        Exclusive with 'instance_id'.

    instance_id (string)
        Attach volume to instance with this ID.
        Exclusive with 'instance_name'.

    device (string)
        The device on the instance through which the volume is exposed (e.g. /dev/sdh)

    size (int)
        The size of the new volume, in GiB. If you're creating the volume from a snapshot
        and don't specify a volume size, the default is the snapshot size. Optionally specified
        at volume creation time; will be ignored afterward. Requires 'volume_name'.

    snapshot_id (string)
        The snapshot ID from which the new Volume will be created. Optionally specified
        at volume creation time; will be ignored afterward. Requires 'volume_name'.

    volume_type (string)
        The type of the volume. Optionally specified at volume creation time; will be ignored afterward.
        Requires 'volume_name'.
        Valid volume types for AWS can be found here:
        http://docs.aws.amazon.com/AWSEC2/latest/UserGuide/EBSVolumeTypes.html

    iops (int)
        The provisioned IOPS you want to associate with this volume. Optionally specified
        at volume creation time; will be ignored afterward. Requires 'volume_name'.

    encrypted (bool)
        Specifies whether the volume should be encrypted. Optionally specified
        at volume creation time; will be ignored afterward. Requires 'volume_name'.

    kms_key_id (string)
        If encrypted is True, this KMS Key ID may be specified to encrypt volume with this key.
        Optionally specified at volume creation time; will be ignored afterward.
        Requires 'volume_name'.
        e.g.: arn:aws:kms:us-east-1:012345678910:key/abcd1234-a123-456a-a12b-a123b4cd56ef

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string)
        that contains a dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-volume-present:
          boto3_ec2.volume_present:
            - name: example
    """

    ret = {"name": name, "result": True, "comment": "", "changes": {}}
    old_dict = {}
    new_dict = {}
    running_states = ("running", "stopped")

    if not salt.utils.data.exactly_one((volume_name, volume_id)):
        raise SaltInvocationError("Exactly one of 'volume_name', 'volume_id',  must be provided.")
    if not salt.utils.data.exactly_one((instance_name, instance_id)):
        raise SaltInvocationError(
            "Exactly one of 'instance_name', or 'instance_id' must be provided."
        )
    if device is None:
        raise SaltInvocationError("Parameter 'device' is required.")
    args = {"region": region, "key": key, "keyid": keyid, "profile": profile}
    if instance_name:
        instance_id = __salt__["boto3_ec2.get_id"](
            name=instance_name, in_states=running_states, **args
        )
        if not instance_id:
            raise SaltInvocationError(f"Instance with Name {instance_name} not found.")

    instances = __salt__["boto3_ec2.find_instances"](
        instance_id=instance_id, return_objs=True, **args
    )
    instance = instances[0]
    if volume_name:
        filters = {}
        filters.update({"tag:Name": volume_name})
        vols = __salt__["boto3_ec2.get_all_volumes"](filters=filters, **args)
        if len(vols) > 1:
            msg = (
                "More than one volume matched volume name {}, can't continue in"
                " state {}".format(volume_name, name)
            )
            raise SaltInvocationError(msg)
        if len(vols) < 1:
            if __opts__["test"]:
                ret["comment"] = (
                    "The volume with name {} is set to be created and attached"
                    " on {}({}).".format(volume_name, instance_id, device)
                )
                ret["result"] = None
                return ret
            _rt = __salt__["boto3_ec2.create_volume"](
                zone_name=instance["Placement"]["AvailabilityZone"],
                size=size,
                snapshot_id=snapshot_id,
                volume_type=volume_type,
                iops=iops,
                encrypted=encrypted,
                kms_key_id=kms_key_id,
                wait_for_creation=True,
                **args,
            )
            if "result" in _rt:
                volume_id = _rt["result"]
            else:
                raise SaltInvocationError(f"Error creating volume with name {volume_name}.")
            _rt = __salt__["boto3_ec2.set_volumes_tags"](
                tag_maps=[
                    {
                        "filters": {"volume_ids": [volume_id]},
                        "tags": {"Name": volume_name},
                    }
                ],
                **args,
            )
            if _rt["success"] is False:
                raise SaltInvocationError(
                    "Error updating requested volume {} with name {}. {}".format(
                        volume_id, volume_name, _rt["comment"]
                    )
                )
            old_dict["volume_id"] = None
            new_dict["volume_id"] = volume_id
        else:
            volume_id = vols[0]
    vols = __salt__["boto3_ec2.get_all_volumes"](volume_ids=[volume_id], return_objs=True, **args)
    if len(vols) < 1:
        raise SaltInvocationError(f"Volume {volume_id} do not exist")
    vol = vols[0]
    instance_zone = instance["Placement"]["AvailabilityZone"]
    vol_zone = vol["AvailabilityZone"]
    if vol_zone != instance_zone:
        raise SaltInvocationError(
            "Volume {} in {} cannot attach to instance {} in {}.".format(
                volume_id, vol_zone, instance_id, instance_zone
            )
        )
    attachments = vol.get("Attachments") or []
    attach_data = attachments[0] if attachments else None
    if attach_data is not None and attach_data.get("InstanceId") is not None:
        if instance_id == attach_data["InstanceId"] and device == attach_data["Device"]:
            ret["comment"] = "The volume {} is attached on {}({}).".format(
                volume_id, instance_id, device
            )
            return ret
        else:
            if __opts__["test"]:
                ret["comment"] = (
                    "The volume {} is set to be detached from {}({} and attached on {}({}).".format(
                        attach_data["InstanceId"],
                        attach_data["Device"],
                        volume_id,
                        instance_id,
                        device,
                    )
                )
                ret["result"] = None
                return ret
            if __salt__["boto3_ec2.detach_volume"](
                volume_id=volume_id, wait_for_detachement=True, **args
            ):
                ret["comment"] = "Volume {} is detached from {}({}).".format(
                    volume_id, attach_data["InstanceId"], attach_data["Device"]
                )
                old_dict["instance_id"] = attach_data["InstanceId"]
                old_dict["device"] = attach_data["Device"]
            else:
                raise SaltInvocationError(
                    "The volume {} is already attached on instance {}({})."
                    " Failed to detach".format(
                        volume_id, attach_data["InstanceId"], attach_data["Device"]
                    )
                )
    else:
        old_dict["instance_id"] = instance_id
        old_dict["device"] = None
    if __opts__["test"]:
        ret["comment"] = "The volume {} is set to be attached on {}({}).".format(
            volume_id, instance_id, device
        )
        ret["result"] = None
        return ret
    if __salt__["boto3_ec2.attach_volume"](
        volume_id=volume_id, instance_id=instance_id, device=device, **args
    ):
        ret["comment"] = " ".join(
            [
                ret["comment"],
                f"Volume {volume_id} is attached on {instance_id}({device}).",
            ]
        )
        new_dict["instance_id"] = instance_id
        new_dict["device"] = device
        ret["changes"] = {"old": old_dict, "new": new_dict}
    else:
        ret["comment"] = "Error attaching volume {} to instance {}({}).".format(
            volume_id, instance_id, device
        )
        ret["result"] = False
    return ret


def private_ips_present(
    name,
    network_interface_name=None,
    network_interface_id=None,
    private_ip_addresses=None,
    allow_reassignment=False,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure an ENI has secondary private ip addresses associated with it

    name (string)
        State definition name

    network_interface_name (string)
        The name of the network interface.

    network_interface_id (string)
        The EC2 network interface id, example eni-123456789.

    private_ip_addresses (list or string)
        The secondary private ip address(es) that should be present on the ENI.

    allow_reassignment (Boolean)
        If true, will reassign a secondary private ip address associated with another
        ENI. If false, state will fail if the secondary private ip address is associated with
        another ENI.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string) that contains a
        dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-private-ips-present:
          boto3_ec2.private_ips_present:
            - name: example
              network_interface_name: eth0
              private_ip_addresses:
                - 10.0.0.5
                - 10.0.0.6
    """

    if not salt.utils.data.exactly_one((network_interface_name, network_interface_id)):
        raise SaltInvocationError(
            "Exactly one of 'network_interface_name', 'network_interface_id' must be provided"
        )

    if not private_ip_addresses:
        raise SaltInvocationError(
            "You must provide the private_ip_addresses to associate with the ENI"
        )

    ret = {
        "name": name,
        "result": True,
        "comment": "",
        "changes": {"old": [], "new": []},
    }

    get_eni_args = {
        "name": network_interface_name,
        "network_interface_id": network_interface_id,
        "region": region,
        "key": key,
        "keyid": keyid,
        "profile": profile,
    }

    eni = __salt__["boto3_ec2.get_network_interface"](**get_eni_args)

    # Check if there are any new secondary private ips to add to the eni
    if eni and eni.get("result", {}).get("private_ip_addresses"):
        for eni_pip in eni["result"]["private_ip_addresses"]:
            ret["changes"]["old"].append(eni_pip["private_ip_address"])

    ips_to_add = []
    for private_ip in private_ip_addresses:
        if private_ip not in ret["changes"]["old"]:
            ips_to_add.append(private_ip)

    if ips_to_add:
        if not __opts__["test"]:
            # Assign secondary private ips to ENI
            assign_ips_args = {
                "network_interface_id": network_interface_id,
                "private_ip_addresses": ips_to_add,
                "allow_reassignment": allow_reassignment,
                "region": region,
                "key": key,
                "keyid": keyid,
                "profile": profile,
            }

            __salt__["boto3_ec2.assign_private_ip_addresses"](**assign_ips_args)

            # Verify secondary private ips were properly assigned to ENI
            eni = __salt__["boto3_ec2.get_network_interface"](**get_eni_args)
            if eni and eni.get("result", {}).get("private_ip_addresses", None):
                for eni_pip in eni["result"]["private_ip_addresses"]:
                    ret["changes"]["new"].append(eni_pip["private_ip_address"])

            ips_not_added = []
            for private_ip in private_ip_addresses:
                if private_ip not in ret["changes"]["new"]:
                    ips_not_added.append(private_ip)

            # Display results
            if ips_not_added:
                ret["result"] = False
                ret["comment"] = (
                    "ips on eni: {}\n"
                    "attempted to add: {}\n"
                    "could not add the following ips: {}\n".format(
                        "\n\t- " + "\n\t- ".join(ret["changes"]["new"]),
                        "\n\t- " + "\n\t- ".join(ips_to_add),
                        "\n\t- " + "\n\t- ".join(ips_not_added),
                    )
                )
            else:
                ret["comment"] = "added ips: {}".format("\n\t- " + "\n\t- ".join(ips_to_add))

            # Verify there were changes
            if ret["changes"]["old"] == ret["changes"]["new"]:
                ret["changes"] = {}

        else:
            # Testing mode, show that there were ips to add
            ret["comment"] = "ips on eni: {}\nips that would be added: {}\n".format(
                "\n\t- " + "\n\t- ".join(ret["changes"]["old"]),
                "\n\t- " + "\n\t- ".join(ips_to_add),
            )
            ret["changes"] = {}
            ret["result"] = None

    else:
        ret["comment"] = "ips on eni: {}".format("\n\t- " + "\n\t- ".join(ret["changes"]["old"]))

        # there were no changes since we did not attempt to remove ips
        ret["changes"] = {}

    return ret


def private_ips_absent(
    name,
    network_interface_name=None,
    network_interface_id=None,
    private_ip_addresses=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure an ENI does not have secondary private ip addresses associated with it

    name (String)
        State definition name

    network_interface_id (String)
        The EC2 network interface id, example eni-123456789

    private_ip_addresses (List or String)
        The secondary private ip address(es) that should be absent on the ENI.

    region (string)
        Region to connect to.

    key (string)
        Secret key to be used.

    keyid (string)
        Access key to be used.

    profile (variable)
        A dict with region, key and keyid, or a pillar key (string) that contains a
        dict with region, key and keyid.

    Example:

    .. code-block:: yaml

        ensure-private-ips-absent:
          boto3_ec2.private_ips_absent:
            - name: example
              network_interface_name: eth0
              private_ip_addresses:
                - 10.0.0.5
                - 10.0.0.6
    """

    if not salt.utils.data.exactly_one((network_interface_name, network_interface_id)):
        raise SaltInvocationError(
            "Exactly one of 'network_interface_name', 'network_interface_id' must be provided"
        )

    if not private_ip_addresses:
        raise SaltInvocationError(
            "You must provide the private_ip_addresses to unassociate with the ENI"
        )
    if not isinstance(private_ip_addresses, list):
        private_ip_addresses = [private_ip_addresses]

    ret = {
        "name": name,
        "result": True,
        "comment": "",
        "changes": {"new": [], "old": []},
    }

    get_eni_args = {
        "name": network_interface_name,
        "network_interface_id": network_interface_id,
        "region": region,
        "key": key,
        "keyid": keyid,
        "profile": profile,
    }

    eni = __salt__["boto3_ec2.get_network_interface"](**get_eni_args)

    # Check if there are any old private ips to remove from the eni
    primary_private_ip = None
    if eni and eni.get("result", {}).get("private_ip_addresses"):
        for eni_pip in eni["result"]["private_ip_addresses"]:
            ret["changes"]["old"].append(eni_pip["private_ip_address"])
            if eni_pip["primary"]:
                primary_private_ip = eni_pip["private_ip_address"]

    ips_to_remove = []
    for private_ip in private_ip_addresses:
        if private_ip in ret["changes"]["old"]:
            ips_to_remove.append(private_ip)
        if private_ip == primary_private_ip:
            ret["result"] = False
            ret["comment"] = (
                "You cannot unassign the primary private ip address ({}) on an "
                "eni\n"
                "ips on eni: {}\n"
                "attempted to remove: {}\n".format(
                    primary_private_ip,
                    "\n\t- " + "\n\t- ".join(ret["changes"]["old"]),
                    "\n\t- " + "\n\t- ".join(private_ip_addresses),
                )
            )
            ret["changes"] = {}
            return ret

    if ips_to_remove:
        if not __opts__["test"]:
            # Unassign secondary private ips to ENI
            assign_ips_args = {
                "network_interface_id": network_interface_id,
                "private_ip_addresses": ips_to_remove,
                "region": region,
                "key": key,
                "keyid": keyid,
                "profile": profile,
            }

            __salt__["boto3_ec2.unassign_private_ip_addresses"](**assign_ips_args)

            # Verify secondary private ips were properly unassigned from ENI
            eni = __salt__["boto3_ec2.get_network_interface"](**get_eni_args)
            if eni and eni.get("result", {}).get("private_ip_addresses", None):
                for eni_pip in eni["result"]["private_ip_addresses"]:
                    ret["changes"]["new"].append(eni_pip["private_ip_address"])
            ips_not_removed = []
            for private_ip in private_ip_addresses:
                if private_ip in ret["changes"]["new"]:
                    ips_not_removed.append(private_ip)

            if ips_not_removed:
                ret["result"] = False
                ret["comment"] = (
                    "ips on eni: {}\n"
                    "attempted to remove: {}\n"
                    "could not remove the following ips: {}\n".format(
                        "\n\t- " + "\n\t- ".join(ret["changes"]["new"]),
                        "\n\t- " + "\n\t- ".join(ips_to_remove),
                        "\n\t- " + "\n\t- ".join(ips_not_removed),
                    )
                )
            else:
                ret["comment"] = "removed ips: {}".format("\n\t- " + "\n\t- ".join(ips_to_remove))

            # Verify there were changes
            if ret["changes"]["old"] == ret["changes"]["new"]:
                ret["changes"] = {}

        else:
            # Testing mode, show that there were ips to remove
            ret["comment"] = "ips on eni: {}\nips that would be removed: {}\n".format(
                "\n\t- " + "\n\t- ".join(ret["changes"]["old"]),
                "\n\t- " + "\n\t- ".join(ips_to_remove),
            )
            ret["changes"] = {}
            ret["result"] = None

    else:
        ret["comment"] = "ips on network interface: {}".format(
            "\n\t- " + "\n\t- ".join(ret["changes"]["old"])
        )

        # there were no changes since we did not attempt to remove ips
        ret["changes"] = {}

    return ret


def launch_template_present(
    name,
    image_id=None,
    instance_type=None,
    key_name=None,
    security_groups=None,
    user_data=None,
    block_device_mappings=None,
    metadata_options=None,
    tag_specifications=None,
    launch_template_data=None,
    version_description=None,
    tags=None,
    set_default=True,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure a launch template exists with the given data.

    Creates the template if it's absent. If it exists and its default version
    (``$Latest`` when ``set_default`` is False) differs from the given data, creates
    a new version from the given data alone and, with ``set_default``, makes it the
    default. Settings not given here are left out of the new version. Nested dicts
    such as ``metadata_options`` only compare the keys given, so values AWS fills
    in itself don't count as drift. ``tags`` and ``version_description`` don't
    count as drift; ``tags`` only applies when the template is created. With no
    data arguments at all, the state only checks that the template exists.

    name (str):
        The name of the launch template.

    image_id (str, optional):
        The AMI ID to use. Leave unset for an EKS managed nodegroup that keeps its
        ``amiType``.

        .. versionchanged:: 2.1.0
            No longer needed to create the template.

    instance_type (str, optional):
        The instance type (e.g. ``t3.medium``).

        .. versionchanged:: 2.1.0
            No longer needed to create the template.

    key_name (str, optional):
        The name of the key pair.

    security_groups (list, optional):
        A list of security group IDs.

    user_data (str, optional):
        User data (plain text; base64-encoded automatically).

    block_device_mappings (list, optional):
        A list of block device mapping dicts, in EC2 API form.

    metadata_options (dict, optional):
        Instance metadata options in EC2 API form, e.g.
        ``{"HttpTokens": "required", "HttpPutResponseHopLimit": 2}``.

        .. versionadded:: 2.1.0

    tag_specifications (list, optional):
        Tags applied to resources launched from the template, in EC2 API form.

        .. versionadded:: 2.1.0

    launch_template_data (dict, optional):
        Any other ``LaunchTemplateData`` keys, in EC2 API form. The arguments above
        override matching keys.

        .. versionadded:: 2.1.0

    version_description (str, optional):
        A description for a version this state creates.

        .. versionadded:: 2.1.0

    tags (dict, optional):
        Tags for the launch template itself, applied at creation.

        .. versionadded:: 2.1.0

    set_default (bool, optional):
        Make a new version the default. Defaults to True.

        .. versionadded:: 2.1.0

    region (str, optional):
        The AWS region to use.

    key (str, optional):
        The AWS secret access key.

    keyid (str, optional):
        The AWS access key ID.

    profile (str, optional):
        The profile to use for AWS credentials.

    Example:

    .. code-block:: yaml

        my-launch-template:
          boto3_ec2.launch_template_present:
            - metadata_options:
                HttpTokens: required
                HttpPutResponseHopLimit: 2
            - security_groups:
              - sg-0123456789abcdef0
            - user_data: |
                #!/bin/bash
                echo hello
            - profile: my-profile

    .. versionadded:: 1.2.0

    .. versionchanged:: 2.1.0
        Creates a new version when the data differs, instead of only checking that
        the template exists. Added ``metadata_options``, ``tag_specifications``,
        ``launch_template_data``, ``version_description``, ``tags`` and
        ``set_default``.
    """
    ret = {"name": name, "changes": {}, "result": True, "comment": ""}
    conn_args = {"region": region, "key": key, "keyid": keyid, "profile": profile}
    data_args = {
        "image_id": image_id,
        "instance_type": instance_type,
        "key_name": key_name,
        "security_groups": security_groups,
        "user_data": user_data,
        "block_device_mappings": block_device_mappings,
        "metadata_options": metadata_options,
        "tag_specifications": tag_specifications,
        "launch_template_data": launch_template_data,
    }

    existing = __salt__["boto3_ec2.describe_launch_templates"](
        launch_template_names=[name], **conn_args
    )

    if isinstance(existing, dict) and existing.get("error"):
        if "InvalidLaunchTemplateName.NotFoundException" not in str(existing["error"]):
            ret["result"] = False
            ret["comment"] = f"Error describing launch template {name}: {existing['error']}"
            return ret
        existing = []

    if not existing:
        if __opts__["test"]:
            ret["result"] = None
            ret["comment"] = f"Launch template {name} would be created."
            return ret

        result = __salt__["boto3_ec2.create_launch_template"](
            name=name,
            version_description=version_description,
            tags=tags,
            **data_args,
            **conn_args,
        )
        if isinstance(result, dict) and result.get("error"):
            ret["result"] = False
            if "InvalidLaunchTemplateName.AlreadyExistsException" in str(result["error"]):
                ret["comment"] = (
                    f"Launch template {name} was created by something else while this state "
                    "ran; run the state again to check its data."
                )
            else:
                ret["comment"] = f"Error creating launch template {name}: {result['error']}"
            return ret

        ret["changes"]["new"] = result
        ret["comment"] = f"Launch template {name} created."
        return ret

    desired = boto3_launch_template.build_data(**data_args)
    if not desired:
        ret["comment"] = f"Launch template {name} already present."
        return ret

    compare_to = "$Default" if set_default else "$Latest"
    versions = __salt__["boto3_ec2.describe_launch_template_versions"](
        name, versions=[compare_to], **conn_args
    )
    if isinstance(versions, dict) and versions.get("error"):
        ret["result"] = False
        ret["comment"] = f"Error describing launch template {name} versions: {versions['error']}"
        return ret
    if not versions:
        ret["result"] = False
        ret["comment"] = f"Launch template {name} has no {compare_to} version."
        return ret

    current = versions[0]
    current_version = current.get("VersionNumber")
    diff = boto3_launch_template.diff_data(desired, current.get("LaunchTemplateData", {}))

    if not diff:
        ret["comment"] = f"Launch template {name} is up to date (version {current_version})."
        return ret

    if __opts__["test"]:
        ret["result"] = None
        ret["changes"] = {"diff": diff}
        ret["comment"] = (
            f"Launch template {name} would get a new version "
            f"(replacing version {current_version})."
        )
        return ret

    result = __salt__["boto3_ec2.create_launch_template_version"](
        name,
        version_description=version_description,
        **data_args,
        **conn_args,
    )
    if isinstance(result, dict) and result.get("error"):
        ret["result"] = False
        ret["comment"] = f"Error creating a version of launch template {name}: {result['error']}"
        return ret

    new_version = result.get("VersionNumber")
    ret["changes"] = {
        "old": {"version": current_version},
        "new": {"version": new_version},
        "diff": diff,
    }

    if set_default:
        modified = __salt__["boto3_ec2.modify_launch_template"](
            name, default_version=new_version, **conn_args
        )
        if isinstance(modified, dict) and modified.get("error"):
            ret["result"] = False
            ret["comment"] = (
                f"Created version {new_version} of launch template {name}, but couldn't "
                f"make it the default: {modified['error']}"
            )
            return ret
        ret["comment"] = f"Launch template {name} version {new_version} created and set as default."
    else:
        ret["comment"] = f"Launch template {name} version {new_version} created."
    return ret


def launch_template_absent(
    name,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure a launch template is absent. Deletes it if present; no-ops if already gone.

    name (str):
        The name of the launch template.

    region (str, optional):
        The AWS region to use.

    key (str, optional):
        The AWS secret access key.

    keyid (str, optional):
        The AWS access key ID.

    profile (str, optional):
        The profile to use for AWS credentials.

    Example:

    .. code-block:: yaml

        my-launch-template:
          boto3_ec2.launch_template_absent:
            - profile: my-profile

    .. versionadded:: 1.2.0
    """
    ret = {"name": name, "changes": {}, "result": True, "comment": ""}

    existing = __salt__["boto3_ec2.describe_launch_templates"](
        launch_template_names=[name],
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )

    if isinstance(existing, dict) and existing.get("error"):
        if "InvalidLaunchTemplateName.NotFoundException" in str(existing["error"]):
            ret["comment"] = f"Launch template {name} already absent."
            return ret
        ret["result"] = False
        ret["comment"] = f"Error describing launch template {name}: {existing['error']}"
        return ret

    if not existing:
        ret["comment"] = f"Launch template {name} already absent."
        return ret

    if __opts__["test"]:
        ret["result"] = None
        ret["comment"] = f"Launch template {name} would be deleted."
        return ret

    result = __salt__["boto3_ec2.delete_launch_template"](
        name=name,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )

    if isinstance(result, dict) and result.get("error"):
        ret["result"] = False
        ret["comment"] = f"Error deleting launch template {name}: {result['error']}"
        return ret

    ret["changes"]["old"] = existing[0] if existing else {}
    ret["comment"] = f"Launch template {name} deleted."
    return ret


def instance_metadata_options(
    name,
    http_tokens=None,
    http_put_response_hop_limit=None,
    http_endpoint=None,
    http_protocol_ipv6=None,
    instance_metadata_tags=None,
    instance_ids=None,
    instance_name=None,
    tags=None,
    filters=None,
    in_states=None,
    region=None,
    key=None,
    keyid=None,
    profile=None,
):
    """
    Ensure the given Instance Metadata Service (IMDS) options are applied to all
    matching instances. Instances can be targeted by ID, Name tag, arbitrary tags,
    or raw boto3 filters — or any combination thereof.

    At least one of ``http_tokens``, ``http_put_response_hop_limit``,
    ``http_endpoint``, ``http_protocol_ipv6``, or ``instance_metadata_tags``
    must be provided.

    name (str):
        Salt state ID.

    http_tokens (str, optional):
        ``"optional"`` or ``"required"``. ``"required"`` enforces IMDSv2.

    http_put_response_hop_limit (int, optional):
        HTTP PUT response hop limit (1-64). Set to ``3`` when using Pod Identity.

    http_endpoint (str, optional):
        ``"enabled"`` or ``"disabled"``.

    http_protocol_ipv6 (str, optional):
        ``"enabled"`` or ``"disabled"``.

    instance_metadata_tags (str, optional):
        ``"enabled"`` or ``"disabled"``.

    instance_ids (list, optional):
        Explicit list of instance IDs to target.

    instance_name (str, optional):
        Target instances by their ``Name`` tag.

    tags (dict, optional):
        Target instances by arbitrary tag key/value pairs.

    filters (list, optional):
        Raw boto3 filter list (``[{"Name": "...", "Values": [...]}]``).
        Applied in addition to any ``instance_ids``, ``instance_name``, or ``tags``.

    in_states (list, optional):
        Restrict to instances in these states. Default: ``["running"]``.

    region (str, optional):
        The AWS region to connect to.

    key (str, optional):
        The AWS secret access key.

    keyid (str, optional):
        The AWS access key ID.

    profile (str, optional):
        The profile to use for AWS credentials.

    Example — enforce IMDSv2 + Pod Identity hop limit on an EKS nodegroup:

    .. code-block:: yaml

        enforce-imds-on-my-nodegroup:
          boto3_ec2.instance_metadata_options:
            - tags:
                eks:cluster-name: my-cluster
                eks:nodegroup-name: my-nodegroup
            - http_tokens: required
            - http_put_response_hop_limit: 3
            - profile: my-profile

    Example — disable IMDS on specific instances:

    .. code-block:: yaml

        disable-imds-on-bastion:
          boto3_ec2.instance_metadata_options:
            - instance_name: bastion-host
            - http_endpoint: disabled
            - profile: my-profile

    .. versionadded:: 1.2.0
    """
    ret = {"name": name, "changes": {}, "result": True, "comment": ""}

    desired = {
        k: v
        for k, v in {
            "http_tokens": http_tokens,
            "http_put_response_hop_limit": (
                int(http_put_response_hop_limit)
                if http_put_response_hop_limit is not None
                else None
            ),
            "http_endpoint": http_endpoint,
            "http_protocol_ipv6": http_protocol_ipv6,
            "instance_metadata_tags": instance_metadata_tags,
        }.items()
        if v is not None
    }

    if not desired:
        ret["result"] = False
        ret["comment"] = (
            "At least one of http_tokens, http_put_response_hop_limit, http_endpoint, "
            "http_protocol_ipv6, or instance_metadata_tags must be provided."
        )
        return ret

    if __opts__["test"]:
        ret["result"] = None
        ret["comment"] = f"Instance metadata options would be applied: {desired}."
        return ret

    instances = __salt__["boto3_ec2.find_instances"](
        instance_id=instance_ids[0] if instance_ids and len(instance_ids) == 1 else None,
        name=instance_name,
        tags=tags,
        filters=filters,
        in_states=in_states or ["running"],
        return_objs=True,
        region=region,
        key=key,
        keyid=keyid,
        profile=profile,
    )

    # find_instances with multiple explicit IDs requires filters
    if instance_ids and len(instance_ids) > 1:
        instances = [i for i in (instances or []) if i["InstanceId"] in instance_ids]

    if not instances:
        ret["comment"] = "No matching running instances found."
        return ret

    updated = []
    already_compliant = []
    errors = []

    for instance in instances:
        iid = instance["InstanceId"]
        meta = instance.get("MetadataOptions", {})

        needs_update = False
        for opt, desired_val in desired.items():
            aws_key = {
                "http_tokens": "HttpTokens",
                "http_put_response_hop_limit": "HttpPutResponseHopLimit",
                "http_endpoint": "HttpEndpoint",
                "http_protocol_ipv6": "HttpProtocolIpv6",
                "instance_metadata_tags": "InstanceMetadataTags",
            }[opt]
            current_val = meta.get(aws_key)
            if opt == "http_put_response_hop_limit":
                if current_val is None or int(current_val) < desired_val:
                    needs_update = True
                    break
            elif current_val != desired_val:
                needs_update = True
                break

        if not needs_update:
            already_compliant.append(iid)
            continue

        resp = __salt__["boto3_ec2.modify_instance_metadata_options"](
            instance_id=iid,
            region=region,
            key=key,
            keyid=keyid,
            profile=profile,
            **desired,
        )

        if resp.get("error"):
            errors.append({"instance_id": iid, "error": resp["error"]})
        else:
            updated.append(iid)

    if errors:
        ret["result"] = False
        ret["comment"] = f"Errors applying instance metadata options: {errors}"
        if updated:
            ret["changes"]["updated"] = updated
        return ret

    if updated:
        ret["changes"] = {"updated": updated, "options": desired}
        ret["comment"] = (
            f"Applied metadata options to {len(updated)} instance(s). "
            f"{len(already_compliant)} already compliant."
        )
    else:
        ret["comment"] = f"All {len(already_compliant)} instance(s) already compliant."

    return ret
