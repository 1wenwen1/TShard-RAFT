#!/usr/bin/env python3
"""查询 vSwitch Zone 信息 + 确认 g8i TDX 可用性"""
import json, sys
from pathlib import Path
from aliyunsdkcore.client import AcsClient
from aliyunsdkcore.request import CommonRequest

config_path = Path(__file__).resolve().parent / "config.json"
with config_path.open() as f:
    config = json.load(f)

client = AcsClient(config["access_key_id"], config["access_key_secret"], config["region_id"])
vswitch_id = config["vswitch_id"]

# 1. 查询你的 vSwitch 在哪个 zone
req = CommonRequest()
req.set_accept_format('json')
req.set_domain('vpc.aliyuncs.com')
req.set_method('POST')
req.set_protocol_type('https')
req.set_version('2016-04-28')
req.set_action_name('DescribeVSwitchAttributes')
req.add_query_param('RegionId', config["region_id"])
req.add_query_param('VSwitchId', vswitch_id)

try:
    resp = json.loads(client.do_action_with_exception(req).decode())
    zone = resp.get("ZoneId", "UNKNOWN")
    print(f"vSwitch: {vswitch_id}")
    print(f"Zone:    {zone}")
    print(f"VPC:     {resp.get('VpcId', 'UNKNOWN')}")
    print(f"CIDR:    {resp.get('CidrBlock', 'UNKNOWN')}")
except Exception as e:
    print(f"查询 vSwitch 失败: {e}")
    sys.exit(1)

# 2. TDX 支持的 zone 列表
tdx_zones = {
    "cn-beijing":     ["cn-beijing-i", "cn-beijing-l"],
    "cn-hongkong":    ["cn-hongkong-b", "cn-hongkong-c", "cn-hongkong-d"],
    "ap-southeast-1": ["ap-southeast-1b"],
}

print()
supported = tdx_zones.get(config["region_id"], [])
if zone in supported:
    print(f"✅ {zone} 支持 TDX! 可以直接在该 zone 下创建 g8i 实例。")
else:
    print(f"❌ {zone} 不支持 TDX。")
    if supported:
        print(f"   {config['region_id']} 下支持 TDX 的可用区: {', '.join(supported)}")
        print(f"   你需要在其中一个可用区下创建新的 vSwitch。")

# 3. 试列 g8i 实例是否可购买
print()
print("--- 检查 g8i 实例类型在目标 zone 是否可购买 ---")
req2 = CommonRequest()
req2.set_accept_format('json')
req2.set_domain('ecs.aliyuncs.com')
req2.set_method('POST')
req2.set_protocol_type('https')
req2.set_version('2014-05-26')
req2.set_action_name('DescribeAvailableResource')
req2.add_query_param('RegionId', config["region_id"])
req2.add_query_param('DestinationResource', 'InstanceType')
req2.add_query_param('InstanceType', 'ecs.g8i.2xlarge')
# 用你当前 zone 查询（即使不支持 TDX，看是否能买到）
req2.add_query_param('ZoneId', zone)
req2.add_query_param('IoOptimized', 'optimized')
req2.add_query_param('InstanceChargeType', 'PostPaid')
req2.add_query_param('SystemDiskCategory', 'cloud_essd')

try:
    resp2 = json.loads(client.do_action_with_exception(req2).decode())
    available = resp2.get("AvailableZones", {}).get("AvailableZone", [])
    if available:
        print(f"✅ ecs.g8i.2xlarge 在 {zone} 可购买")
    else:
        print(f"⚠️  ecs.g8i.2xlarge 在 {zone} 不可购买或库存不足")
except Exception as e:
    print(f"查询失败: {e}")
