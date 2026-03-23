from abc import ABC, abstractmethod

from typing import List, Union, Optional, Any, Dict


class DataStream(ABC):

    def __init__(self, stream_id: str) -> None:
        self.stream_id: str = stream_id

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria is None:
            return data_batch
        return [data for data in data_batch if criteria in str(data)]

    def get_all_stats(self) -> Dict[str, Union[str, int, float]]:
        return {"stream_id": self.stream_id}


class SensorStream(DataStream):

    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.sensor_type: str = "Environmental Data"
        self.critical_alerts: int = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        required_sensor: List[str] = ["temp", "humidity", "pressure"]
        try:
            for data in data_batch:
                item, value = data.split(":")
                item = str(item)
                if item == "temp":
                    value = float(value)
                value = int(value)
                if item not in required_sensor:
                    self.critical_alerts += 1
            sensor_count: int = len(data_batch)
            temp_sum: float = sum(float(str(sensor.split(":")[1]))
                                  for sensor in data_batch
                                  if "temp:" in sensor)
            temp_count: int = sum(1 for sensor in data_batch
                                  if "temp:" in sensor)
            temp_avg: float = temp_sum / temp_count if temp_count else 0
            if self.critical_alerts > 0:
                raise Exception
            result = (f"Processig sensor batch: [{', '.join(data_batch)}]\n"
                      f"Sensor analysis: {sensor_count} readings processed,"
                      f" avg temp: {temp_avg}°C")
            return result
        except Exception as e:
            print(f"Error: Invalid data / {e}")
            return f"Error: Invalid data / {e}"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria == "high_priority":
            filtered_sensor = [
                sensor for sensor in data_batch
                if "temp:" in sensor and float(sensor.split(":")[1]) >= 30
            ]
            self.critical_alerts += len(filtered_sensor)
            return filtered_sensor
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats_res = {
            "critical_alert": self.critical_alerts
        }
        return stats_res


class TransactionStream(DataStream):

    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.transaction_type = "Financial Data"
        self.critical_alerts = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        required_trans = ["buy", "sell"]
        try:
            for data in data_batch:
                item, value = data.split(":")
                item = str(item)
                value = int(value)
                if item not in required_trans:
                    self.critical_alerts = 1
            operations = len(data_batch)
            net_flow = 0
            if self.critical_alerts > 0:
                raise Exception
            for trans in data_batch:
                if "buy:" in str(trans):
                    net_flow += int(str(trans).split(":")[1])
                if "sell:" in str(trans):
                    net_flow -= int(str(trans).split(":")[1])
            sign = "+" if net_flow >= 0 else ""
            result = (f"Processing transaction batch: "
                      f"[{', '.join(data_batch)}]\n"
                      f"Transaction analysis: {operations} operations,"
                      f" net flow: {sign}{net_flow} units")
            return result
        except Exception as e:
            print(f"Error: Invalid data / {e}")
            return f"Error: Invalid data / {e}"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria == "high_priority":
            filtered_trans = [
                trans for trans in data_batch
                if ("buy" in trans or "sell" in trans)
                and int(trans.split(":")[1]) >= 100
            ]
            self.critical_alerts += len(filtered_trans)
            return filtered_trans
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats_res = {
            "critical_alert": self.critical_alerts
        }
        return stats_res


class EventStream(DataStream):

    def __init__(self, stream_id: str) -> None:
        super().__init__(stream_id)
        self.event_type = "System Events"
        self.critical_alerts = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        required_event = ["login", "logout", "error"]
        try:
            for data in data_batch:
                if data not in required_event:
                    self.critical_alerts += 1
            if self.critical_alerts > 0:
                raise Exception
            event_count = len(data_batch)
            error_count = sum(1 for event in data_batch
                              if "error" in str(event).lower())
            result = (f"Processing event batch: [{', '.join(data_batch)}]\n"
                      f"Event analysis: {event_count} events, "
                      f"{error_count} error detected")
            return result
        except Exception as e:
            print(f"Error: Invalid data / {e}")
            return f"Error: Invalid data / {e}"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria == "high_priority":
            filtered_events = [
                event for event in data_batch
                if "error" in event.lower()
            ]
            self.critical_alerts += len(filtered_events)
            return filtered_events
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        stats_res = {
            "critical_alert": self.critical_alerts
        }
        return stats_res


class StreamProcessor():
    def __init__(self) -> None:
        self.streams: List[DataStream] = []
        self.processed_batched: int = 0

    def add_stream(self, stream: DataStream) -> None:
        self.streams.append(stream)

    def process_all_batches(self, batches: List[List[Any]]) -> str:
        print("\n=== Polymorphic Stream Processing ===")
        print("Processing mixed stream types through unified interface...")
        print("\nBatch 1 Results:")

        try:
            for stream, batch in zip(self.streams, batches):
                res = stream.process_batch(batch)
                if "Error:" in res:
                    raise Exception
                if isinstance(stream, SensorStream):
                    print(f"- Sensor data: {len(batch)} reading processed")
                elif isinstance(stream, TransactionStream):
                    print(f"- Transaction data: {len(batch)} "
                          f"operations processed")
                elif isinstance(stream, EventStream):
                    print(f"- Event data: {len(batch)} events processed")
        except Exception as e:
            print(f"Error: {e} invalid data")
            return f"Error: {e} invalid data"

    def filter_all(self, batches: List[Any],
                   criteria: Optional[str] = None) -> List[List[Any]]:
        try:
            for stream, batch in zip(self.streams, batches):
                res = stream.filter_data(batch, criteria)
                print(res)
        except Exception:
            print("Error: filtering data.")

    def get_all_stats(self) -> List[Dict[str, Union[str, int, float]]]:
        return [stream.get_stats() for stream in self.streams]


def main() -> None:

    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===")

    # sensor stream - initialization
    sensor_stream_1 = SensorStream("SENSOR_001")
    sensor_batch = ["temp:45.5", "temp:32.5", "humidity:65", "pressure:1013"]
    print("\nInitializing Sensor Stream...")
    print(f"Stream ID: {sensor_stream_1.stream_id}, "
          f"Type: {sensor_stream_1.sensor_type}")
    print(sensor_stream_1.process_batch(sensor_batch))

    # transaction stream - initialization
    trans_stream_1 = TransactionStream("TRANS_001")
    trans_batch = ["buy:100", "sell:150", "buy:75"]
    print("\nInitializing Transaction Stream...")
    print(f"Stream ID: {trans_stream_1.stream_id}, "
          f"Type: {trans_stream_1.transaction_type}")
    print(trans_stream_1.process_batch(trans_batch))

    # event stream - initialization
    event_stream_1 = EventStream("EVENT_001")
    event_batch = ["login", "error", "logout"]
    print("\nInitializing Event Stream...")
    print(f"Stream ID: {event_stream_1.stream_id}, "
          f"Type: {event_stream_1.event_type}")
    print(event_stream_1.process_batch(event_batch))

    # streams creation
    sensor_stream_2 = SensorStream("SENSOR_002")
    transaction_stream_2 = TransactionStream("TRANS_002")
    event_stream_2 = EventStream("EVENT_002")

    # polymorphism demonstration

    processor = StreamProcessor()
    processor.add_stream(sensor_stream_2)
    processor.add_stream(transaction_stream_2)
    processor.add_stream(event_stream_2)

    batches = [
        ["temp:20", "temp:25"],
        ["buy:50", "sell:200", "sell:10", "buy:5"],
        ["login", "logout", "error"]
    ]

    # processing with polymorphic behavior
    processor.process_all_batches(batches)

    sensor_stream_1.filter_data(sensor_batch, "high_priority")
    hp_sen = sensor_stream_1.get_stats()
    hp_sen = hp_sen["critical_alert"]
    hp_sens_alert = f"{hp_sen} critical sensor alerts, "if hp_sen >= 2 else \
                    f"{hp_sen} critical sensor alert, " if hp_sen == 1 else ''

    trans_stream_1.filter_data(trans_batch, "high_priority")
    hp_trans = trans_stream_1.get_stats()
    hp_trans = hp_trans["critical_alert"]
    hp_trans_alert = f"{hp_trans} large transactions, " if hp_trans >= 2 else \
                     f"{hp_trans} large transaction, " if hp_trans == 1 else ''

    event_stream_1.filter_data(event_batch, "high_priority")
    hp_ev = event_stream_1.get_stats()
    hp_ev = hp_ev["critical_alert"]
    hp_event_alert = f"{hp_ev} critical error alerts" if hp_ev >= 2 else \
                     f"{hp_ev} critical error alert" if hp_ev == 1 else ''
    print("\nStream filtering active: High-priority data only")
    print(f"Filtered results: {hp_sens_alert}{hp_trans_alert}{hp_event_alert}")
    print("\nAll streams processed successfully. Nexus throughput optimal.")


if __name__ == "__main__":
    main()
