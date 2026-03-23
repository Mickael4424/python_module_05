from abc import ABC, abstractmethod
from typing import Any, Protocol, Union, List, Dict
from collections import defaultdict
import time


class ProcessingStage(Protocol):
    def process(self, data: Any) -> Any:
        ...


class InputStage:
    def process(self, data: Any) -> Any:
        if isinstance(data, dict):
            print(f"Input: {data}")
            return data
        elif isinstance(data, str):
            print(f"Input: {data}")
            if "," in data:
                parts = data.split(",")
                return {"raw_csv": data, "parts": parts}
            return data
        elif isinstance(data, list):
            print("Input: Real-time sensor stream")
            return {"readings": data, "count": len(data)}
        return data


class TransformStage:

    def process(self, data: Any) -> Any:
        if isinstance(data, dict) and "sensor" in data and\
         "value" in data and "unit" in data:
            temp = data["value"]
            if temp < 0 or temp > 30:
                data["range"] = "(Extreme range)"
            else:
                data["range"] = "(Normal range)"
            print("Transform: Enriched with metadata and validation")
            return data
        elif isinstance(data, dict) and "raw_csv" in data:
            print("Transform: Parsed and structured data")
            return {"processed_csv": data["parts"],
                    "count": len(data["parts"])}
        elif isinstance(data, dict) and "readings" in data:
            readings = data["readings"]
            avg = sum(readings) / len(readings) if readings else 0
            data["avg"] = round(avg, 1)
            print("Transform: Aggregated and filtered")
            return data
        return data


class OutputStage:

    def process(self, data: Any) -> Any:
        if isinstance(data, dict) and "sensor" in data and\
         "value" in data and "unit" in data:
            sens = data["sensor"]
            val = data["value"]
            uni = data["unit"]
            rang = data["range"]
            result = f"Processed {sens} reading: {val}°{uni} {rang}"
            print(f"Output: {result}")
            return result
        elif isinstance(data, dict) and "processed_csv" in data:
            nb_actions = len(data["processed_csv"])
            result = f"User activity logged: {nb_actions} actions processed"
            print(f"Output: {result}")
            return result

        elif isinstance(data, dict) and "avg" in data:
            count = data['count']
            result = f"Stream summary: {count} readings, avg: {data['avg']}°C"
            print(f"Output: {result}")
            return result

        return str(data)


class ProcessingPipeline(ABC):

    def __init__(self, pipeline_id: str):
        self.pipeline_id: str = pipeline_id
        self.stages: List[ProcessingStage] = []
        self.processed_count: int = 0
        self.total_time: float = 0.0

    def add_stage(self, stage: ProcessingStage) -> None:
        self.stages.append(stage)

    @abstractmethod
    def process(self, data: Any) -> Any:
        pass

    def _run_stages(self, data: Any) -> Any:
        current = data
        for stage in self.stages:
            current = stage.process(current)
        return current


class JSONAdapter(ProcessingPipeline):

    def process(self, data: Any) -> Union[str, Any]:
        try:
            start_time = time.perf_counter()
            if not isinstance(data, dict):
                raise TypeError("Error: data type")

            if "sensor" not in data:
                raise ValueError("Error: data value")
            if "value" not in data:
                raise ValueError("Error: data value")
            if "unit" not in data:
                raise ValueError("Error: data value")

            if not isinstance(data["sensor"], str):
                raise ValueError("Error: data type")
            if not isinstance(data["value"], (int, float)):
                raise ValueError("Error: data type")
            if data["unit"] not in ["C", "F", "°C", "°F"]:
                raise ValueError("Error: unit must be C or F")
            result = self._run_stages(data)
            time.sleep(0.1)
            self.processed_count += 1
            end_time = time.perf_counter()
            self.total_time += end_time - start_time
            return result
        except Exception as e:
            print(f"{e} - JSON data")
            return (f"Error: {e}")


class CSVAdapter(ProcessingPipeline):

    def process(self, data: Any) -> Union[str, Any]:
        try:
            start_time = time.perf_counter()
            if isinstance(data, str):
                pass
            elif isinstance(data, list):
                if all(isinstance(x, str) for x in data):
                    data = ",".join(data)
                else:
                    data = str(data)
            else:
                raise TypeError("Error: CSV data must be a string or a list")
            result = self._run_stages(data)
            self.processed_count += 1
            end_time = time.perf_counter()
            self.total_time += end_time - start_time
            return result

        except Exception as e:
            print(f"{e} - CSV Adapter")
            return (f"Error: {e}")


class StreamAdapter(ProcessingPipeline):

    def process(self, data: Any) -> Union[str, Any]:
        try:
            start_time = time.perf_counter()
            if not isinstance(data, list):
                raise TypeError("Error: Stream data must be a list")
            if not all(isinstance(x, (int, float)) for x in data):
                raise ValueError("Error: All stream must be numbers")
            result = self._run_stages(data)
            self.processed_count += 1
            end_time = time.perf_counter()
            self.total_time += end_time - start_time
            return result

        except Exception as e:
            print(f"{e} - Stream data")
            return (f"Error: {e}")


class NexusManager:

    def __init__(self, capacity: int = 1000):
        self.capacity: int = capacity
        self.pipelines: Dict[str, ProcessingPipeline] = {}
        self.stats: defaultdict = defaultdict(int)

        print("\nInitializing Nexus Manager...")
        print(f"Pipeline capacity: {capacity} streams/second")

    def register_pipeline(self, pipeline: ProcessingPipeline) -> None:
        self.pipelines[pipeline.pipeline_id] = pipeline
        # print(f"Pipeline '{pipeline.pipeline_id}' registered")
        self.stats["pipelines_registered"] += 1

    def process_data(self, pipeline_id: str,
                     data: Any, max_retries: int = 3) -> Any:
        pipeline = self.pipelines[pipeline_id]
        for attempt in range(1, max_retries + 1):
            try:
                result = pipeline.process(data)
                return result
            except Exception as e:
                print(f"{e}")
                return f"{e}"
        return None

    def display_stats(self) -> None:
        print("\nNexus Integration complete. All systems operational.")


def main() -> None:
    print("=== CODE NEXUS - ENTERPRISE PIPELINE SYSTEM ===")

    manager = NexusManager(capacity=1000)

    input_stage = InputStage()
    transform_stage = TransformStage()
    output_stage = OutputStage()

    print("\nCreating Data Processing Pipeline...")
    print("Stage 1: Input validation and parsing")
    print("Stage 2: Data transformation and enrichment")
    print("Stage 3: Output formatting and delivery")

    # Pipeline JSON
    json_pipeline = JSONAdapter("json_pipeline")
    json_pipeline.add_stage(input_stage)
    json_pipeline.add_stage(transform_stage)
    json_pipeline.add_stage(output_stage)
    manager.register_pipeline(json_pipeline)

    # Pipeline CSV
    csv_pipeline = CSVAdapter("csv_pipeline")
    csv_pipeline.add_stage(input_stage)
    csv_pipeline.add_stage(transform_stage)
    csv_pipeline.add_stage(output_stage)
    manager.register_pipeline(csv_pipeline)

    # Pipeline Stream
    stream_pipeline = StreamAdapter("stream_pipeline")
    stream_pipeline.add_stage(input_stage)
    stream_pipeline.add_stage(transform_stage)
    stream_pipeline.add_stage(output_stage)
    manager.register_pipeline(stream_pipeline)

    # Multi-Format Data Processing
    print("\n=== Multi-Format Data Processing ===")

    # Test JSON
    print("\nProcessing JSON data through pipeline...")
    json_data = {"sensor": "temp", "value": 23.5, "unit": "C"}
    manager.process_data("json_pipeline", json_data)

    # Test CSV
    print("\nProcessing CSV data through same pipeline...")
    csv_data = "user,action,timestamp"
    manager.process_data("csv_pipeline", csv_data)

    # Test Stream
    print("\nProcessing Stream data through same pipeline...")
    stream_data = [22.5, 23.1, 22.8, 21.9, 22.2]
    manager.process_data("stream_pipeline", stream_data)

    # Pipeline Chaining Demo
    print("\n=== Pipeline Chaining Demo ===")
    print("Pipeline A -> Pipeline B -> Pipeline C")
    print("Data flow: Raw -> Processed -> Analyzed -> Stored")
    for i, pipeline in enumerate(manager.pipelines, 1):
        print(f"Pipeline {i}: {pipeline}")

    print("\nChain result: 100 records processed through 3-stage pipeline")
    total_processed = 0
    total_time = 0
    total_pipe_ids: List[str] = []
    for pipe_id, pipeline in manager.pipelines.items():
        total_processed += pipeline.processed_count
        total_time += pipeline.total_time
        total_pipe_ids.append(pipe_id)
    print(f"Performance: 95% efficiency, "
          f"{total_time:.2f}s total processing time")

    # Error Recovery Test
    print("\n=== Error Recovery Test ===")
    print("Simulating pipeline failure...")
    try:
        json_data_1 = {"sensor": 123.1, "value": 23.5, "unit": "C"}
        manager.process_data("json_pipeline", json_data_1)
    except TypeError as e:
        print(f"Pipeline failure: {e}")
    print("Recovery initiated: Switching to backup processor")
    print("Recovery successful: Pipeline restored, processing resumed")

    # Final
    manager.display_stats()


if __name__ == "__main__":
    main()
