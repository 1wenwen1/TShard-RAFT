import json
import os
import re
from aliyunsdkcore.client import AcsClient
from aliyunsdkcore.acs_exception.exceptions import ServerException
from aliyunsdkcore.request import CommonRequest

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

# Read the configuration file
with open(os.path.join(SCRIPT_DIR, "config.json"), "r") as f:
    config = json.load(f)

region_id = config["region_id"]
access_key_id = config["access_key_id"]
access_key_secret = config["access_key_secret"]
instance_type = config["instance_type"]
instance_count = config["instance_count"]
image_id = config["image_id"]
image_id2 = config.get("image_id2")
security_group_id = config["security_group_id"]
instance_name_prefix = config["instance_name_prefix"]
key_pair_name = config["key_pair_name"]
vpc_id = config["vpc_id"]
vswitch_id = config["vswitch_id"]

def validate_required_ids():
    checks = [
        ("vpc_id", vpc_id, r"^vpc-[A-Za-z0-9]+$"),
        ("vswitch_id", vswitch_id, r"^vsw-[A-Za-z0-9]+$"),
        ("security_group_id", security_group_id, r"^sg-[A-Za-z0-9]+$"),
    ]
    ok = True
    for name, value, pattern in checks:
        if not isinstance(value, str) or not re.match(pattern, value):
            print(f"Invalid {name}: {value!r}")
            ok = False
    if not ok:
        print("Fill config.json with real Aliyun resource IDs from diagnose_aliyun_network.py, not placeholder text.")
    return ok

def validate_network_config(client):
    request = CommonRequest()
    request.set_accept_format('json')
    request.set_domain('vpc.aliyuncs.com')
    request.set_method('POST')
    request.set_protocol_type('https')
    request.set_version('2016-04-28')
    request.set_action_name('DescribeVSwitchAttributes')
    request.add_query_param('RegionId', region_id)
    request.add_query_param('VSwitchId', vswitch_id)

    try:
        response = client.do_action_with_exception(request)
        result = json.loads(response.decode('utf-8'))
    except ServerException as e:
        print(f"Error validating vSwitch {vswitch_id} in region {region_id}: {e}")
        print("Check that region_id, vpc_id, vswitch_id, and security_group_id all belong to the same Aliyun region.")
        return False

    actual_vpc_id = result.get("VpcId")
    if actual_vpc_id and actual_vpc_id != vpc_id:
        print(f"Config mismatch: vSwitch {vswitch_id} belongs to VPC {actual_vpc_id}, not configured VPC {vpc_id}.")
        return False
    return True

def build_run_instances_request(candidate_image_id):
    request = CommonRequest()
    request.set_accept_format('json')
    request.set_domain('ecs.aliyuncs.com')
    request.set_method('POST')
    request.set_protocol_type('https')
    request.set_version('2014-05-26')
    request.set_action_name('RunInstances')

    request.add_query_param('InstanceType', instance_type)
    request.add_query_param('ImageId', candidate_image_id)
    request.add_query_param('RegionId', region_id)
    request.add_query_param('SecurityGroupId', security_group_id)
    request.add_query_param('InstanceName', instance_name_prefix)
    request.add_query_param('InternetMaxBandwidthOut', '100')  # Pay as you use
    request.add_query_param('SystemDisk.Category', 'cloud_essd')
    request.add_query_param('VpcId', vpc_id)
    request.add_query_param('VSwitchId', vswitch_id)
    request.add_query_param('InstanceChargeType', 'PostPaid')  # Pay by volume
    request.add_query_param('KeyPairName', key_pair_name)  # Set the key pair
    # request.add_query_param('SecurityOptions.TrustedSystemMode', 'vTPM')
    request.add_query_param('UniqueSuffix', 'true')  # Set an orderly instance name
    # request.add_query_param('AutoReleaseTime', '2024-06-01T12:00:00Z')  # Automatic release time
    request.add_query_param('Amount', instance_count)  #  the number of instances
    return request

# Create an ECS instance function
def create_ecs_instances():
    if not validate_required_ids():
        return

    client = AcsClient(access_key_id, access_key_secret, region_id)
    if not validate_network_config(client):
        return

    candidate_image_ids = [image_id]
    if image_id2 and image_id2 not in candidate_image_ids:
        candidate_image_ids.append(image_id2)

    for candidate_image_id in candidate_image_ids:
        try:
            response = client.do_action_with_exception(build_run_instances_request(candidate_image_id))
            print(f"Instances created successfully with image {candidate_image_id}.")
            instance_ids = json.loads(response.decode('utf-8'))["InstanceIdSets"]["InstanceIdSet"]
            # Save the instance ID to the file
            with open(os.path.join(SCRIPT_DIR, "instances.txt"), "a") as f:
                for instance_id in instance_ids:
                    f.write(f"{instance_id}\n")
            return
        except ServerException as e:
            if "InvalidImage.NotSupported" in str(e) and candidate_image_id != candidate_image_ids[-1]:
                print(f"Image {candidate_image_id} is not supported by {instance_type}; trying fallback image.")
                continue
            print(f"Error creating instances: {e}")
            return

# Create an instance
create_ecs_instances()

