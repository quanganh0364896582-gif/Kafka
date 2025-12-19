# import pika
from confluent_kafka import Producer  # Giữ lại import Producer
import uuid
import argparse
import yaml
import json
import sys

import torch

import src.Log
# from src.RpcClient import RpcClient # Thay thế bằng KafkaRpcClient
from src.RpcClient import KafkaRpcClient
from src.Scheduler import Scheduler
from src.partition.consumers import MessageSender, MessageReceiver

parser = argparse.ArgumentParser(description="Split learning framework")
parser.add_argument('--layer_id', type=int, required=True, help='ID of layer, start from 1')
parser.add_argument('--device', type=str, required=False, help='Device of client')

args = parser.parse_args()

with open('cfg/config.yaml', 'r', encoding='utf-8') as file:
    config = yaml.safe_load(file)

if __name__ == "__main__":
    if config["partition"]["auto"] and config["partition"]["re-measure"]:
        layer_id = args.layer_id
        if layer_id == 1:
            app = MessageSender(config)
        else:
            app = MessageReceiver(config)
        app.run()
        app.clean()

    client_id = uuid.uuid4()
    kafka_bootstrap_servers = config["kafka"]["bootstrap-servers"]

    src.Log.print_with_color("[>>>] Client sending registration message to server...", "red")
    data = {"action": "REGISTER", "client_id": str(client_id), "layer_id": args.layer_id,
            "message": "Hello from Client!"}

    device = None

    if args.device is None:
        if torch.cuda.is_available():
            device = "cuda"
            print(f"Using device: {torch.cuda.get_device_name(0)}")  # Sửa lỗi nhỏ: dùng index 0
        else:
            device = "cpu"
            print(f"Using device: CPU")
    else:
        device = args.device
        print(f"Using device: {device}")

    # ➡️ ĐÃ SỬA: Loại bỏ việc khởi tạo Producer không cần thiết tại đây.
    # Logic khởi tạo Producer (với MAX_MESSAGE_BYTES) đã được chuyển vào Scheduler
    # và KafkaRpcClient để đảm bảo cấu hình 20MB.

    # Khởi tạo Scheduler
    scheduler = Scheduler(client_id, args.layer_id, None, device, config["kafka"])

    # Khởi tạo KafkaRpcClient (đảm nhận việc gửi Request/lắng nghe Reply)
    client = KafkaRpcClient(
        client_id,
        args.layer_id,
        kafka_bootstrap_servers,
        scheduler.inference_func,
        scheduler.check_compress_func,
        device
    )

    # ➡️ Thêm Producer từ KafkaRpcClient vào Scheduler (để Scheduler có thể gửi dữ liệu)
    # Vì Producer cần cấu hình MAX_MESSAGE_BYTES, chúng ta sẽ khởi tạo nó trong Scheduler.
    # Tuy nhiên, trong cấu trúc hiện tại, Scheduler cần Producer để gửi dữ liệu.
    # VUI LÒNG ĐẢM BẢO RẰNG HÀM INIT CỦA SCHEDULER TỰ KHỞI TẠO PRODUCER NỘI BỘ

    # ➡️ SỬA LỖI: Cập nhật Scheduler bằng Producer đã cấu hình 20MB từ KafkaRpcClient
    # Để đơn giản, ta sẽ cho Scheduler tự khởi tạo Producer 20MB.
    # (Hành động này đã được thực hiện trong Scheduler.py - self.producer = Producer(producer_conf))

    client.send_to_server(data)
    client.wait_response()

    # producer.flush(30) # Không cần thiết vì Producer chính đã được flush trong KafkaRpcClient.close()

    src.Log.print_with_color("[Client] RPC process finished.", "green")