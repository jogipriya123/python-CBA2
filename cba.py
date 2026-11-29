
import datetime
import statistics
import functools


# 1. DECORATOR FOR AUDIT LOGGING
def audit_logger(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        print(f"[AUDIT] Running {func.__name__} at {datetime.datetime.now()}")
        return func(*args, **kwargs)

    return wrapper


# 2. OOP & DATA STRUCTURES
class EnergySensor:

    def __init__(self, block_name, threshold_kwh):
        self.block_name = block_name
        self.threshold_kwh = threshold_kwh
        self.all_readings = []

    def ingest_data(self, raw_data):
        """
        raw_data contains tuples (hour_int, kwh_float).
        Valid hours are 0 to 23.
        Negative kwh values are ignored.
        """

        for entry in raw_data:

            hour, kwh = entry

            if hour < 0 or hour > 23:
                continue

            if kwh < 0:
                continue

            self.all_readings.append(entry)


# 3. GENERATOR FOR MEMORY-EFFICIENT STREAMING
def spike_stream(readings, threshold):
    """
    Yields readings where kwh strictly exceeds threshold.
    """

    for hour, kwh in readings:
        if kwh > threshold:
            yield (hour, kwh)


# 4. CAMPUS AUDIT REPORT
class CampusAuditReport(EnergySensor):

    def __init__(self, block_name, threshold_kwh, tariff_rate=8.5):

        super().__init__(block_name, threshold_kwh)

        self.tariff_rate = tariff_rate

    @audit_logger
    def generate_summary(self):

        total_kwh = sum(kwh for hour, kwh in self.all_readings)
        
        total_cost = total_kwh * self.tariff_rate

        spikes = list(spike_stream(self.all_readings, self.threshold_kwh))

        total_spikes = len(spikes)

        peak_kwh = max(
            (kwh for hour, kwh in self.all_readings),
            default=0
        )

        hourly_values = [kwh for hour, kwh in self.all_readings]

        mean_consumption = (
            statistics.mean(hourly_values)
            if hourly_values else 0
        )

        return {
            "block_name": self.block_name,
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "total_spikes": total_spikes,
            "peak_kwh": peak_kwh,
            "mean_consumption": mean_consumption
        }


# --- TEST HARNESS ---
if __name__ == "__main__":

    cs_block = CampusAuditReport(
        "Computer Science Block",
        threshold_kwh=50.0,
        tariff_rate=9.0
    )

    admin_block = CampusAuditReport(
        "Admin Block",
        threshold_kwh=30.0
    )

    cs_data = [
        (0, 42.5),
        (1, -15.0),
        (2, 55.0),
        (25, 60.0),
        (3, 50.0),
        (4, 72.0)
    ]

    admin_data = [
        (0, 20.0),
        (1, 35.0)
    ]

    cs_block.ingest_data(cs_data)
    admin_block.ingest_data(admin_data)

    # Verify isolation between instances
    assert len(cs_block.all_readings) == 4
    assert len(admin_block.all_readings) == 2

    # Verify generator behavior
    stream = spike_stream(
        cs_block.all_readings,
        cs_block.threshold_kwh
    )

    assert hasattr(stream, '__next__')
    assert list(stream) == [(2, 55.0), (4, 72.0)]

    # Verify decorator metadata and summary
    assert cs_block.generate_summary.__name__ == "generate_summary"

    report = cs_block.generate_summary()

    assert isinstance(report, dict)
    assert report.get("total_kwh") == 219.5

    print("\nAll assertions passed!")
print("\n----- CAMPUS AUDIT REPORT -----")

for key, value in report.items():
    print(f"{key}: {value}")
