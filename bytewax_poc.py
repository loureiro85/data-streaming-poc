import random
from datetime import timedelta, datetime, timezone

import bytewax.operators as op
import bytewax.operators.windowing as win
from bytewax.inputs import SimplePollingSource
from bytewax.connectors.stdio import StdOutSink
from bytewax.dataflow import Dataflow

class Color:
    RED = "\033[91m"
    BLUE = "\033[94m"
    RESET = "\033[0m"

class SensorSource(SimplePollingSource):
    def __init__(self):
        """Initialize the sensor source to poll every 1 second."""
        super().__init__(interval=timedelta(seconds=1))

    def next_item(self):
        """Generate a batch of 3 random sensor readings."""
        readings = []
        for i in range(1, 4):
            temperature = round(random.uniform(15, 35), 2)
            readings.append({
                "device_id": f"sensor-{i}",
                "temperature_celsius": temperature
            })
        return readings

def log_incoming(step_id, items):
    """Format and print the incoming batch of sensor readings with ANSI colors."""
    current_sec = datetime.now().strftime("%Ss")
    formatted_temps = []
    for r in items:
        temp = r['temperature_celsius']
        # Red if warm (>24), Blue if cold (<=24)
        color = Color.RED if temp > 24 else Color.BLUE
        formatted_temps.append(f"{color}{temp:.1f}°C{Color.RESET}")
        
    print(f"{current_sec}: {' | '.join(formatted_temps)}")

def builder():
    """Initialize an empty list to accumulate temperatures for a new window."""
    return []

def folder(acc, reading):
    """Append the new temperature reading to the accumulated list."""
    acc.append(reading["temperature_celsius"])
    return acc

def merger(acc1, acc2):
    """Merge two accumulated lists of temperatures (required by fold_window)."""
    return acc1 + acc2

def calculate_avg(key__meta_temps):
    """Calculate the mean average temperature from the accumulated list."""
    device_id, (meta, temps) = key__meta_temps
    avg_temp = round(sum(temps) / len(temps), 2)
    return {"device_id": device_id, "avg_temperature": avg_temp}

def format_alert(reading):
    """Format a high-temperature reading into an alert string."""
    return f"🚨 STATEFUL ALERT 🚨 Device: {reading['device_id']}, 3s Avg Temp: {reading['avg_temperature']}°C"

# ==========================================
# Dataflow Definition
# ==========================================

flow = Dataflow("stateful_temperature_alerts")

# 1. Generate 3 random sensor readings.
stream = op.input("sensor_input", flow, SensorSource())

# 2. Log sensors reading and apply colors based on temperature.
op.inspect("incoming", stream, log_incoming)

# 3. Unpack the array of 3 readings into individual events. Example: [1, 2, 3] -> 1, 2, 3.
stream = op.flat_map("flatten", stream, lambda items: items)

# 4. Separate data by device_id to handle each device independently.
keyed_stream = op.key_on("key_by_device", stream, lambda reading: reading["device_id"])

clock = win.SystemClock()
windower = win.SlidingWindower(
    length=timedelta(seconds=3), 
    offset=timedelta(seconds=1), 
    align_to=datetime(2023, 1, 1, tzinfo=timezone.utc)
)

# 5. Accumulate all temperatures for each device into a stateful list using a 3-second sliding window.
window_out = win.fold_window(
    "3s_moving_window",
    keyed_stream,
    clock,
    windower,
    builder,
    folder,
    merger
)

# 6. Calculate the mean average temperature from the accumulated list.
avg_stream = op.map("calc_avg", window_out.down, calculate_avg)

# 7. Filter out any averages that are less than or equal to 30.0°C.
filtered_stream = op.filter(
    "high_avg_filter", 
    avg_stream, 
    lambda reading: reading["avg_temperature"] > 30
)

# 8. Transform the high-temperature averages into a readable alert string.
alert_stream = op.map("format_alert", filtered_stream, format_alert)

# 9. Output the final alert string to the terminal.
op.output("stdout", alert_stream, StdOutSink())
