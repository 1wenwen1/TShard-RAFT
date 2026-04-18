import json
import time
from aliyunsdkcore.client import AcsClient
from aliyunsdkecs.request.v20140526.StartInstanceRequest import StartInstanceRequest
from aliyunsdkecs.request.v20140526.DescribeInstancesRequest import DescribeInstancesRequest

# 加载配置
with open("./deployment/config.json", "r") as f:
    config = json.load(f)

client = AcsClient(config["access_key_id"], config["access_key_secret"], config["region_id"])
instance_id = "i-2ze8vsliv1f34s02l0wb"

# 发送开机请求
try:
    req_start = StartInstanceRequest()
    req_start.set_InstanceId(instance_id)
    client.do_action_with_exception(req_start)
    print(f"实例 {instance_id} 正在启动，等待分配网络...")
    time.sleep(10) # 给一点开机时间
except Exception as e:
    print(f"启动可能由于已经处于运行中而跳过，具体信息: {e}")

# 获取公网 IP
req_desc = DescribeInstancesRequest()
req_desc.set_InstanceIds(json.dumps([instance_id]))
response = client.do_action_with_exception(req_desc)
data = json.loads(response)

instances = data.get('Instances', {}).get('Instance', [])
if instances:
    ips = instances[0].get('PublicIpAddress', {}).get('IpAddress', [])
    if ips:
        print(f"\n✅ Controller 启动成功! 它的公网 IP 是: {ips[0]}")
    else:
        print("\n❌ 启动成功，但该实例没有分配公网 IP，请检查阿里云后台配置。")
else:
    print("\n❌ 未找到该实例，请检查 Instance ID 或 Region 设置是否正确。")
