import json
import time
from aliyunsdkcore.client import AcsClient
from aliyunsdkecs.request.v20140526.StopInstanceRequest import StopInstanceRequest
from aliyunsdkecs.request.v20140526.DescribeInstancesRequest import DescribeInstancesRequest

# 加载配置
with open("./deployment/config.json", "r") as f:
    config = json.load(f)

client = AcsClient(config["access_key_id"], config["access_key_secret"], config["region_id"])
instance_id = "i-2ze8vsliv1f34s02l0wb"

# 发送关机请求
try:
    req_stop = StopInstanceRequest()
    req_stop.set_InstanceId(instance_id)
    # ===== 关键修改：开启停机不收费 (StopCharging) =====
    req_stop.set_StoppedMode("StopCharging") 
    
    print(f"📡 正在向阿里云发送节省停机(StopCharging)指令: {instance_id} ...")
    client.do_action_with_exception(req_stop)
    print("✅ 节省停机指令发送成功，机器正在安全下电...")
    
except Exception as e:
    print(f"⚠️ 关机请求遇阻 (可能已经关机或不支持节省停机)，具体信息: {e}")

# 循环检查实例状态，直到显示 Stopped
print("⏳ 等待确认关机状态...")
for _ in range(12): # 尝试等1分钟
    time.sleep(5)
    try:
        req_desc = DescribeInstancesRequest()
        req_desc.set_InstanceIds(json.dumps([instance_id]))
        response = client.do_action_with_exception(req_desc)
        data = json.loads(response)
        
        instances = data.get('Instances', {}).get('Instance', [])
        if instances:
            current_status = instances[0].get('Status')
            print(f"当前状态: {current_status}")
            if current_status == 'Stopped':
                print(f"\n🎉 完美！Controller ({instance_id}) 已彻底进入节省停机模式 (Stopped)。")
                print(">>> 此时您的 CPU 与 内存 费用已停止计算，仅保留系统盘收取微量存储费。")
                break
        else:
            print("\n❌ 未找到该实例，可能已被删除。")
            break
    except Exception as e:
        print(f"状态查询出错: {e}")
else:
    print("\n⚠️ 等待超时，实例可能仍在 Stopping 过程中，请稍后再查或去阿里云控制台确认。")
