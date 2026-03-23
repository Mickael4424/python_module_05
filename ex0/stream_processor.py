from abc import ABC, abstractmethod
from typing import Any, List, Union


class DataProcessor(ABC):

    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    def format_output(self, result: str) -> str:
        return f"Output: {result}"


class NumericProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        try:
            if not isinstance(data, (list, int, float)):
                return False
            if isinstance(data, list):
                return all(isinstance(x, (int, float)) for x in data)
            else:
                return True
        except Exception:
            return False

    def process(self, data: Any) -> str:
        if not self.validate(data):
            return "Error: Invalid numeric data"
        if isinstance(data, list):
            numeric_data: List[Union[int, float]] = data
            count: int = len(numeric_data)
            t: Union[int, float] = sum(numeric_data)
            avg: float = t / count
            return f"Processed {count} numeric values, sum={t}, avg={avg:.1f}"
        else:
            return f"Processed 1 numeric value, sum={data}, avg={data:.1f}"


class TextProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        try:
            return isinstance(data, str)
        except Exception:
            return False

    def process(self, data: Any) -> str:
        if not self.validate(data):
            return "Error: Invalid string data"
        text_data: str = data
        c_count: int = len(text_data)
        w_count: int = len(text_data.split())
        return f"Processed text: {c_count} characters, {w_count} words"


class LogProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        try:
            if not isinstance(data, str):
                return False
            log_indicators: List[str] = ["ERROR:", "INFO:"]
            return any(indicator in data for indicator in log_indicators)
        except Exception:
            return False

    def process(self, data: Any) -> str:
        if not self.validate(data):
            return "Error: Invalid log data"
        log_data: str = data
        level: str
        message: str
        if "ERROR:" in log_data:
            level = "[ALERT] ERROR"
            message = log_data.replace("ERROR:", "").strip()
        elif "INFO:" in log_data:
            level = "[INFO] INFO"
            message = log_data.replace("INFO:", "").strip()
        else:
            return "Error: Unknown log format"
        return f"{level} level detected: {message}"


def main() -> None:

    num: NumericProcessor = NumericProcessor()
    text: TextProcessor = TextProcessor()
    log: LogProcessor = LogProcessor()

    num_data: List[int] = [1, 2, 3, 4, 5]
    text_data: str = "Hello Nexus World"
    log_data: str = "ERROR: Connection timeout"

    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===")

    # Numeric processor
    print("\nInitializing Numeric Processor...")

    print(f"Processing data: {num_data}")
    if num.validate(num_data):
        print("Validation: Numeric data verified")
    else:
        print("Validation: Error Non-numeric data1")
    print(num.format_output(num.process(num_data)))

    # Text processor
    print("\nInitializing Text Processor...")

    print(f'Processing data: "{text_data}"')
    if text.validate(text_data):
        print("Validation: Text data verified")
    else:
        print("Validation: Error Non-text data")
    print(text.format_output(text.process(text_data)))

    # Log processor
    print("\nInitializing Log Processor...")

    print(f'Processing data: "{log_data}"')
    if log.validate(log_data):
        print("Validation: Log entry verified")
    else:
        print("Validation: Error Non-log data")
    print(log.format_output(log.process(log_data)))

    # Polymorphic Processing Demo
    print("\n=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    processors: List[DataProcessor] = [num, text, log]
    data_types: List[Any] = [[1, 2, 3], "Hello 42Nice", "INFO: System ready"]
    for i, (processor, data) in enumerate(zip(processors, data_types), 1):
        if processor.validate(data):
            result: str = processor.process(data)
            print(f"Result {i}: {result}")

    print("\nFoundation systems online. Nexus ready for advanced streams.")


if __name__ == "__main__":
    main()
