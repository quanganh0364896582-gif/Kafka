from src.Tracker_threading import Tracker
import yaml
import multiprocessing as mp
from multiprocessing import Process, Manager

if __name__ == "__main__":
    try:
        with open('cfg/config.yaml', 'r') as file:
            config = yaml.safe_load(file)

        with Manager() as manager:
            # Queues
            img_queue = mp.Queue()
            bbox_queue = mp.Queue()

            # Shared dict
            shared_dict = manager.dict()
            shared_dict["start_signal"] = False
            shared_dict["start_time_programming"] = -1
            shared_dict["origin_img_size"] = (-1, -1)

            # Data dict
            dict_data = manager.dict({
                "Time": -1,
                "PointCut": -1,
                "[T]totalTM": -1,
                "[T]FPSR": -1,
                "[1]totalFr": -1,
                "[1]totalTm": -1,
                "[1]outSze[T]": -1,
                "[1]outSze[2]": -1,
                "[2]totalTm": -1,
                "[2]outSize": -1
            })

            tracker_app = Tracker(
                config,
                img_queue,
                bbox_queue,
                shared_dict,
                dict_data
            )

            print("[Main] Starting tracker...")
            tracker_app.run()

    except FileNotFoundError:
        print("Error: 'cfg/config.yaml' not found. Please run this script from the project root.")
    except Exception as e:
        print(f"Failed to start processes: {e}")
