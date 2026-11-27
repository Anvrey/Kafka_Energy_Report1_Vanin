import json
import math
import os
import uuid
from datetime import datetime, timezone

import faust
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy

GUARANTEE = os.environ.get("GUARANTEE", "exactly_once")

WINDOW_MS = 60 * 1000
GRACE_MS = 15 * 1000
READING_STEP_SEC = 15
ZONE_MULTIPLIERS = {"night": 0.5, "day": 1.0, "peak": 1.5}

app = faust.App(
    f"lviv-stream-{GUARANTEE}",
    broker="kafka://localhost:9092",
    store="memory://",
    processing_guarantee=GUARANTEE,
    topic_partitions=6,
    topic_replication_factor=1,
    web_port=6066,
)


class Contract(faust.Record, serializer="json"):
    meter_id: str
    district: str
    consumer_class: str
    contract_limit_kw: float
    base_rate_uah: float


class Reading(faust.Record, serializer="json"):
    meter_id: str
    district: str
    ts: int
    active_power: float
    reactive_power: float
    voltage: float
    current: float
    frequency: float
    power_factor: float
    tariff_zone: str


class EnrichedReading(faust.Record, serializer="json"):
    meter_id: str
    district: str
    ts: int
    active_power: float
    reactive_power: float
    voltage: float
    current: float
    frequency: float
    power_factor: float
    tariff_zone: str
    consumer_class: str
    contract_limit_kw: float
    effective_rate_uah: float
    cost_uah: float
    is_overload: bool


contracts_topic = app.topic("grid.contracts", key_type=str, value_type=Contract)
raw_topic = app.topic("grid.raw", key_type=str, value_type=Reading)
enriched_topic = app.topic("grid.enriched", key_type=str, value_type=EnrichedReading)

# Таблиці стану Faust для join профілювання та віконної агрегації
contract_table = app.Table("meter_contracts", default=dict, partitions=6)
profile_table = app.Table("meter_profiles", default=dict, partitions=6)
window_table = app.Table("window_state", default=dict, partitions=6)

NS = uuid.UUID("6f1c1d6e-3c1a-4a55-9a7e-2b7f0c0d4a04")
session = None
prepared = {}
dirty_profiles = {}
state = {
    "watermark": 0,
    "late_dropped": 0,
    "joined": 0,
    "processed": 0,
    "windows_flushed": 0,
}


def cassandra():
    global session
    if session is None:
        cluster = Cluster(
            ["127.0.0.1"],
            protocol_version=5,
            load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
        )
        session = cluster.connect("lviv_streaming")
        prepared["event"] = session.prepare(
            "INSERT INTO lviv_streaming.consumption_event_log "
            "(district_name, day_bucket, event_time, event_id, event_type, meter_id, payload) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        prepared["window"] = session.prepare(
            "INSERT INTO lviv_streaming.window_aggregates "
            "(district_name, window_start, readings_count, total_consumption_kwh, "
            "total_cost_uah, contract_overloads, avg_voltage, min_voltage, max_voltage, avg_frequency) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        prepared["profile"] = session.prepare(
            "INSERT INTO lviv_streaming.consumer_profile_state "
            "(meter_id, district_name, consumer_class, contract_limit_kw, readings_count, mean_power, "
            "std_power, max_power, total_cost_uah, voltage_events, theft_events, last_seen) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
    return session


def to_dt(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).replace(tzinfo=None)


def write_event(event_type, district, ts_ms, meter_id, payload):
    # Детермінований UUID версії 5 забезпечує ідемпотентність запису
    event_id = uuid.uuid5(NS, f"{event_type}|{district}|{meter_id}|{ts_ms}")
    dt = to_dt(ts_ms)
    cassandra().execute(
        prepared["event"],
        (district, dt.date(), dt, event_id, event_type, meter_id, json.dumps(payload, ensure_ascii=False)),
    )


def flush_window(key, st):
    district = st.get("district")
    wstart = st.get("wstart")
    n = st.get("n", 0)
    if not district or not wstart or n == 0:
        return
    kwh = round(st["kw"] * READING_STEP_SEC / 3600.0, 3)
    cost_uah = round(st["cost"], 2)
    overloads = int(st.get("overloads", 0))
    avg_v = round(st["v"] / n, 2)
    avg_f = round(st["f"] / n, 3)
    cassandra().execute(
        prepared["window"],
        (district, to_dt(wstart), n, kwh, cost_uah, overloads, avg_v, float(st["vmin"]), float(st["vmax"]), avg_f),
    )
    write_event("CONSUMPTION_RECORDED", district, wstart, "DISTRICT_AGG", {
        "window_start": wstart,
        "readings": n,
        "total_consumption_kwh": kwh,
        "total_cost_uah": cost_uah,
        "contract_overloads": overloads,
        "avg_voltage": avg_v,
        "avg_frequency": avg_f,
    })
    state["windows_flushed"] += 1
    print(
        f"[window] Район {district}, {to_dt(wstart)}, показань {n}, "
        f"{kwh} кВт год, нараховано {cost_uah} грн"
    )


@app.agent(contracts_topic)
async def contracts_agent(stream):
    # Наповнення таблиці стану договорів KTable для операції join
    async for c in stream:
        contract_table[c.meter_id] = {
            "consumer_class": c.consumer_class,
            "contract_limit_kw": c.contract_limit_kw,
            "base_rate_uah": c.base_rate_uah,
        }


@app.agent(raw_topic)
async def join_agent(stream):
    # Stateful Stream Table Join потоку телеметрії grid.raw з таблицею договорів meter_contracts за ключем meter_id
    async for r in stream:
        c_info = contract_table.get(r.meter_id)
        if not c_info or "base_rate_uah" not in c_info:
            is_comm = r.active_power > 3.5
            c_info = {
                "consumer_class": "commercial" if is_comm else "residential",
                "contract_limit_kw": 15.0 if is_comm else 5.0,
                "base_rate_uah": 6.20 if is_comm else 4.32,
            }

        zone_mult = ZONE_MULTIPLIERS.get(r.tariff_zone, 1.0)
        eff_rate = round(c_info["base_rate_uah"] * zone_mult, 4)
        step_kwh = max(0.0, r.active_power) * READING_STEP_SEC / 3600.0
        cost_uah = round(step_kwh * eff_rate, 6)
        is_overload = r.active_power > c_info["contract_limit_kw"]

        enriched = EnrichedReading(
            meter_id=r.meter_id,
            district=r.district,
            ts=r.ts,
            active_power=r.active_power,
            reactive_power=r.reactive_power,
            voltage=r.voltage,
            current=r.current,
            frequency=r.frequency,
            power_factor=r.power_factor,
            tariff_zone=r.tariff_zone,
            consumer_class=c_info["consumer_class"],
            contract_limit_kw=c_info["contract_limit_kw"],
            effective_rate_uah=eff_rate,
            cost_uah=cost_uah,
            is_overload=is_overload,
        )
        state["joined"] += 1
        await enriched_topic.send(key=r.meter_id, value=enriched)


@app.agent(enriched_topic)
async def profile_agent(stream):
    # Профілювання споживачів за алгоритмом Велфорда на збагаченому після join потоці
    async for r in stream:
        cassandra()
        st = profile_table.get(r.meter_id)
        if not st or "n" not in st:
            st = {
                "district": r.district,
                "cls": r.consumer_class,
                "limit_kw": r.contract_limit_kw,
                "n": 0,
                "mean": 0.0,
                "m2": 0.0,
                "max": 0.0,
                "cost": 0.0,
                "volt_ev": 0,
                "theft_ev": 0,
                "last": 0,
            }

        z = 0.0
        if st["n"] >= 20:
            std = math.sqrt(st["m2"] / (st["n"] - 1))
            if std > 0:
                z = (r.active_power - st["mean"]) / std

        if r.voltage < 210 or r.voltage > 240:
            st["volt_ev"] += 1
            write_event(
                "VOLTAGE_DEVIATION",
                r.district,
                r.ts,
                r.meter_id,
                {"voltage": r.voltage, "norm": "210-240", "consumer_class": r.consumer_class},
            )

        zero_power_with_load = r.active_power < 0.05 and r.current > 0.5
        sudden_drop = st["n"] >= 20 and st["mean"] > 0.2 and z < -3 and r.active_power < 0.05
        if zero_power_with_load or sudden_drop:
            st["theft_ev"] += 1
            write_event(
                "THEFT_SUSPECTED",
                r.district,
                r.ts,
                r.meter_id,
                {
                    "active_power": r.active_power,
                    "current": r.current,
                    "z_score": round(z, 2),
                    "contract_limit_kw": r.contract_limit_kw,
                },
            )

        st["n"] += 1
        delta = r.active_power - st["mean"]
        st["mean"] += delta / st["n"]
        st["m2"] += delta * (r.active_power - st["mean"])
        st["max"] = max(st["max"], r.active_power)
        st["cost"] += r.cost_uah
        st["cls"] = r.consumer_class
        st["limit_kw"] = r.contract_limit_kw
        st["last"] = r.ts
        profile_table[r.meter_id] = st
        dirty_profiles[r.meter_id] = st
        state["processed"] += 1


@app.agent(enriched_topic)
async def window_agent(stream):
    # Однохвилинні вікна Tumbling Windows по районах на результатах Stream Table Join
    async for r in stream:
        cassandra()
        wstart = (r.ts // WINDOW_MS) * WINDOW_MS
        if state["watermark"] > 0 and wstart + WINDOW_MS + GRACE_MS <= state["watermark"]:
            state["late_dropped"] += 1
            continue

        key = f"{r.district}|{wstart}"
        st = window_table.get(key)
        if not st or "n" not in st:
            st = {
                "district": r.district,
                "wstart": wstart,
                "n": 0,
                "kw": 0.0,
                "cost": 0.0,
                "overloads": 0,
                "v": 0.0,
                "f": 0.0,
                "vmin": 9999.0,
                "vmax": 0.0,
                "closed": False,
            }
        st["n"] += 1
        st["kw"] += max(0.0, r.active_power)
        st["cost"] += r.cost_uah
        if r.is_overload:
            st["overloads"] += 1
        st["v"] += r.voltage
        st["f"] += r.frequency
        st["vmin"] = min(st["vmin"], r.voltage)
        st["vmax"] = max(st["vmax"], r.voltage)
        window_table[key] = st

        if r.ts > state["watermark"]:
            state["watermark"] = r.ts
            for k in list(window_table.keys()):
                item = window_table.get(k)
                if item and "wstart" in item and not item.get("closed"):
                    if item["wstart"] + WINDOW_MS <= state["watermark"]:
                        flush_window(k, item)
                        item["closed"] = True
                        window_table[k] = item


@app.timer(5.0)
async def flush_profiles():
    if not dirty_profiles:
        return
    sess = cassandra()
    batch = dict(dirty_profiles)
    dirty_profiles.clear()

    rows = []
    for meter_id, st in batch.items():
        std = math.sqrt(st["m2"] / (st["n"] - 1)) if st["n"] > 1 else 0.0
        rows.append((
            meter_id,
            st["district"],
            st["cls"],
            float(st["limit_kw"]),
            st["n"],
            round(st["mean"], 3),
            round(std, 3),
            round(st["max"], 3),
            round(st["cost"], 2),
            st["volt_ev"],
            st["theft_ev"],
            to_dt(st["last"]),
        ))

    execute_concurrent_with_args(sess, prepared["profile"], rows, concurrency=50)
    print(
        f"[profiles] збережено {len(rows)} профілів, join подій {state['joined']}, "
        f"оброблено {state['processed']}, закритих вікон {state['windows_flushed']}"
    )


if __name__ == "__main__":
    app.main()
