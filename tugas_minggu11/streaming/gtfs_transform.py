"""Aturan transformasi GTFS-Realtime (dipakai Spark di spark_elt.py dan oleh notebook).

Masukan berupa snapshot feed mentah persis seperti yang disimpan di lapisan bronze MinIO (bytes protobuf
dengan ekstensi NYCT). Untuk setiap snapshot:
  1. snapshot yang belum berubah sejak snapshot sebelumnya pada feed yang sama dilewati;
  2. nilai yang tidak dikirim feed diisi: arah kosong = utara (atau dari trip_id), status kendaraan
     kosong = IN_TRANSIT_TO;
  3. prediksi kedatangan yang sudah lewat dibuang, sehingga setiap perjalanan menghasilkan satu observasi
     di stasiun berikutnya;
  4. keterlambatan dihitung terhadap jadwal statis GTFS (feed MTA tidak punya kolom keterlambatan);
  5. observasi diagregasi per menit × rute × arah dan per jam × stasiun × rute.

Jadwal statis juga dibaca dari salinan mentahnya di MinIO, bukan langsung dari situs MTA.
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import re
import time
import zipfile
from collections import defaultdict
from dataclasses import astuple, dataclass
from typing import NamedTuple
from zoneinfo import ZoneInfo

from nyct_gtfs.compiled_gtfs import gtfs_realtime_pb2, nyct_subway_pb2

NY = ZoneInfo("America/New_York")
# dt.UTC baru ada sejak Python 3.11, sedangkan image Spark memakai Python yang lebih lama.
UTC = dt.timezone.utc  # noqa: UP017
# Kunci perjalanan = waktu berangkat, rute, dan arah, misalnya "084600_A..S".
# Akhiran pola rute di belakangnya diabaikan agar trip realtime cocok dengan jadwal statis.
TRIP_KEY = re.compile(r"^(\d{6}_[^.]+\.\.[NS])")
LATE_SECONDS = 300            # terlambat = lebih dari 5 menit
MAX_DELAY_SECONDS = 3 * 3600  # selisih lebih besar berarti bukan perjalanan yang sama
TRIP_STATE_SECONDS = 2 * 3600  # posisi kereta yang tidak terlihat lagi selama 2 jam dilupakan

STOPPED_AT = gtfs_realtime_pb2.VehiclePosition.STOPPED_AT
SOUTH = nyct_subway_pb2.NyctTripDescriptor.SOUTH
ADDED, REMOVED = 1, 2  # exception_type di calendar_dates.txt


def utc_time(seconds: float) -> dt.datetime:
    """Detik Unix → datetime UTC."""
    return dt.datetime.fromtimestamp(seconds, UTC)


def seconds_after_midnight(hhmmss: str) -> int:
    """'25:10:00' → 90600. Jadwal GTFS boleh lewat dari 24 jam (perjalanan lewat tengah malam)."""
    hours, minutes, seconds = map(int, hhmmss.split(":"))
    return hours * 3600 + minutes * 60 + seconds


# ---------------------------------------------------------------------------------------------
# Jadwal statis
# ---------------------------------------------------------------------------------------------

class Schedule:
    """Jadwal statis GTFS: jam kedatangan terjadwal per (layanan, kunci perjalanan, stasiun).

    Jam disimpan sebagai detik sejak tengah malam hari layanan. Isi ZIP diberikan pemanggil (dibaca dari
    lapisan bronze MinIO), sehingga transformasi tidak bergantung pada situs MTA.
    """

    def __init__(self) -> None:
        self.version: str | None = None                      # kunci objek ZIP yang sedang dipakai
        self.arrivals: dict[tuple[str, str, str], int] = {}  # (service, trip key, stop) -> detik
        self.calendar: list[dict] = []                        # baris calendar.txt
        self.exceptions: dict[tuple[str, str], int] = {}      # (service, yyyymmdd) -> ADDED/REMOVED
        self.stop_names: dict[str, str] = {}
        self.trip_count = 0

    def load(self, version: str, zip_bytes: bytes) -> None:
        """Membaca jadwal dari isi ZIP GTFS statis."""
        archive = zipfile.ZipFile(io.BytesIO(zip_bytes))

        def read(name: str) -> csv.DictReader:
            return csv.DictReader(io.TextIOWrapper(archive.open(name), "utf-8-sig"))

        # trip_id statis -> (service_id, kunci perjalanan)
        trips = {}
        for row in read("trips.txt"):
            key = TRIP_KEY.match(row["trip_id"].split("_", 1)[-1])
            if key:
                trips[row["trip_id"]] = (row["service_id"], key.group(1))

        arrivals = {}
        for row in read("stop_times.txt"):
            trip = trips.get(row["trip_id"])
            if trip is None or not row["arrival_time"]:
                continue
            service_id, trip_key = trip
            seconds = seconds_after_midnight(row["arrival_time"])
            arrivals.setdefault((service_id, trip_key, row["stop_id"]), seconds)

        self.arrivals = arrivals
        self.calendar = list(read("calendar.txt"))
        self.exceptions = {(row["service_id"], row["date"]): int(row["exception_type"])
                           for row in read("calendar_dates.txt")}
        self.stop_names = {row["stop_id"]: row["stop_name"] for row in read("stops.txt")}
        self.trip_count = len(trips)
        self.version = version

    def services_on(self, day: dt.date) -> list[str]:
        """service_id yang berlaku pada satu hari: calendar.txt ditambah pengecualian."""
        ymd = day.strftime("%Y%m%d")
        weekday = day.strftime("%A").lower()  # nama kolom di calendar.txt, misalnya "monday"
        active = []
        for row in self.calendar:
            service_id = row["service_id"]
            runs_today = row[weekday] == "1" and row["start_date"] <= ymd <= row["end_date"]
            removed = self.exceptions.get((service_id, ymd)) == REMOVED
            if runs_today and not removed:
                active.append(service_id)
        for (service_id, date), kind in self.exceptions.items():
            if date == ymd and kind == ADDED and service_id not in active:
                active.append(service_id)
        return active

    def scheduled_time(self, trip_key: str, stop_id: str, service_day: dt.date) -> float | None:
        """Waktu kedatangan terjadwal (detik Unix), atau None bila tidak ada di jadwal."""
        midnight = dt.datetime.combine(service_day, dt.time(), NY)
        for service_id in self.services_on(service_day):
            seconds = self.arrivals.get((service_id, trip_key, stop_id))
            if seconds is not None:
                return (midnight + dt.timedelta(seconds=seconds)).timestamp()
        return None


schedule = Schedule()

# State yang dibawa dari satu micro-batch ke micro-batch berikutnya
trip_state: dict[str, dict] = {}    # trip_id -> stasiun berikutnya pada snapshot terakhir
last_snapshot: dict[str, int] = {}  # nama feed -> timestamp snapshot terbaru yang sudah diproses


def reset_state() -> None:
    trip_state.clear()
    last_snapshot.clear()


def prune_trip_state(latest_feed_time: int) -> int:
    """Melupakan perjalanan yang tidak terlihat lagi selama 2 jam (diukur dari waktu feed, bukan jam
    dinding, agar pemrosesan data lama tetap benar). Mengembalikan jumlah yang dihapus."""
    stale = [trip_id for trip_id, state in trip_state.items()
             if state["seen"] < latest_feed_time - TRIP_STATE_SECONDS]
    for trip_id in stale:
        del trip_state[trip_id]
    return len(stale)


# ---------------------------------------------------------------------------------------------
# Decode satu snapshot feed
# ---------------------------------------------------------------------------------------------

class Observation(NamedTuple):
    """Satu kereta yang masih berjalan, diamati pada satu snapshot (satu baris silver)."""
    minute: dt.datetime        # menit snapshot (UTC)
    route_id: str
    direction: str             # "N" atau "S"
    stop: str                  # kode stasiun berikutnya tanpa akhiran arah, misalnya "127"
    delay_s: float | None      # prediksi − jadwal; None bila tidak ada jadwal pembanding
    observed_at: dt.datetime   # waktu snapshot feed (UTC)
    feed: str
    trip_id: str
    stop_id: str               # kode stasiun lengkap dengan arah, misalnya "127N"
    predicted_at: dt.datetime  # prediksi tiba di stasiun berikutnya (UTC)


class StoppedTrains(NamedTuple):
    """Jumlah kereta yang sedang berhenti di stasiun pada satu menit, per rute dan arah."""
    minute: dt.datetime
    route_id: str
    direction: str
    count: int


def decode(value: bytes, feed_name: str):
    """Men-decode satu snapshot feed menjadi catatan (jenis, isi):

        ("snapshot", (feed, waktu))   snapshot baru yang diproses
        ("obs", Observation)          satu per perjalanan yang masih punya prediksi
        ("arrival", dokumen)          kereta yang sudah melewati stasiun sejak snapshot sebelumnya
        ("alert", dokumen)            gangguan layanan
        ("stopped", StoppedTrains)    kereta yang sedang berhenti, per rute dan arah
        ("duplicate", (feed, waktu))  satu-satunya catatan bila feed belum berubah
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(bytes(value))
    feed_time = feed.header.timestamp or int(time.time())

    if feed_time <= last_snapshot.get(feed_name, 0):
        yield "duplicate", (feed_name, feed_time)
        return
    last_snapshot[feed_name] = feed_time
    yield "snapshot", (feed_name, feed_time)

    minute = utc_time(feed_time - feed_time % 60)
    stopped = defaultdict(int)  # (rute, arah) -> jumlah kereta yang berhenti
    for entity in feed.entity:
        if entity.HasField("vehicle"):
            vehicle = entity.vehicle
            if is_stopped(vehicle):
                stopped[(vehicle.trip.route_id, direction_of(vehicle.trip))] += 1
        elif entity.HasField("trip_update"):
            yield from observe_trip(entity.trip_update, feed_name, feed_time, minute)
        elif entity.HasField("alert"):
            yield "alert", alert_document(entity, feed_name, feed_time)

    for (route_id, direction), count in stopped.items():
        yield "stopped", StoppedTrains(minute, route_id, direction, count)


def observe_trip(trip_update, feed_name: str, feed_time: int, minute: dt.datetime):
    """Observasi satu perjalanan pada satu snapshot.

    Menghasilkan satu Observation untuk stasiun berikutnya, dan satu dokumen kedatangan bila
    kereta sudah melewati stasiun yang tercatat sebagai stasiun berikutnya pada snapshot sebelumnya.
    """
    # Prediksi yang lebih dari 30 detik sebelum snapshot sudah lewat dan dibuang.
    upcoming = [stop for stop in trip_update.stop_time_update
                if predicted_time(stop) >= feed_time - 30]
    if not upcoming:
        return  # semua prediksi perjalanan ini sudah lewat
    next_stop = upcoming[0]
    predicted = predicted_time(next_stop)
    trip = trip_update.trip
    direction = direction_of(trip)
    delay = delay_seconds(trip, next_stop.stop_id, predicted, feed_time)
    yield "obs", Observation(minute, trip.route_id, direction, next_stop.stop_id[:3], delay,
                             utc_time(feed_time), feed_name, trip.trip_id, next_stop.stop_id,
                             utc_time(predicted))

    previous = trip_state.get(trip.trip_id)
    if previous is not None:
        moved_on = previous["stop"] != next_stop.stop_id
        arrived = previous["predicted"] <= feed_time + 60
        if moved_on and arrived:
            yield "arrival", arrival_record(trip, direction, previous, feed_name, feed_time)

    trip_state[trip.trip_id] = {
        "stop": next_stop.stop_id,
        "predicted": predicted,
        "delay": delay,
        "seen": feed_time,
    }


def predicted_time(stop_time_update) -> int:
    """Waktu prediksi tiba di stasiun (atau berangkat, bila waktu tiba kosong)."""
    return stop_time_update.arrival.time or stop_time_update.departure.time


def direction_of(trip) -> str:
    """Arah "N"/"S" dari ekstensi NYCT; bila kosong, dari trip_id ("..S"), selain itu "N"."""
    nyct = trip.Extensions[nyct_subway_pb2.nyct_trip_descriptor]
    if nyct.HasField("direction"):
        return "S" if nyct.direction == SOUTH else "N"
    return "S" if "..S" in trip.trip_id else "N"


def is_stopped(vehicle) -> bool:
    """Status kosong berarti IN_TRANSIT_TO (nilai bawaan GTFS-RT), jadi bukan berhenti."""
    return vehicle.HasField("current_status") and vehicle.current_status == STOPPED_AT


def delay_seconds(trip, stop_id: str, predicted: int, feed_time: int) -> float | None:
    """Keterlambatan = prediksi − jadwal statis.

    None bila perjalanan tidak ada di jadwal statis, atau bila selisihnya lebih dari 3 jam
    (berarti bukan perjalanan yang sama, misalnya di batas hari layanan).
    """
    if trip.start_date:
        service_day = dt.datetime.strptime(trip.start_date, "%Y%m%d").date()
    else:
        service_day = dt.datetime.fromtimestamp(feed_time, NY).date()
    key = TRIP_KEY.match(trip.trip_id)
    if key is None:
        return None
    scheduled = schedule.scheduled_time(key.group(1), stop_id, service_day)
    if scheduled is None:
        return None
    delay = predicted - scheduled
    return delay if abs(delay) <= MAX_DELAY_SECONDS else None


def arrival_record(trip, direction: str, previous: dict, feed_name: str, feed_time: int) -> dict:
    """Kereta yang tiba di stasiun `previous["stop"]` (satu baris silver arrivals)."""
    stop_id = previous["stop"]
    return {
        "arrival_id": f"{trip.start_date}|{trip.trip_id}|{stop_id}",
        "start_date": trip.start_date,
        "trip_id": trip.trip_id,
        "route_id": trip.route_id,
        "direction": direction,
        "stop_id": stop_id,
        "stop_name": schedule.stop_names.get(stop_id),
        "arrived_at": utc_time(previous["predicted"]),
        "delay_s": previous["delay"],
        "feed": feed_name,
        "observed_at": utc_time(feed_time),
    }


def alert_document(entity, feed_name: str, feed_time: int) -> dict:
    """Satu gangguan layanan (satu baris silver alerts)."""
    alert = entity.alert
    english = (t.text for t in alert.header_text.translation if t.language in ("", "en"))
    # Alert NYCT menyebut perjalanan yang terdampak, tidak selalu rutenya.
    routes = {informed.route_id or informed.trip.route_id for informed in alert.informed_entity}
    trips = {informed.trip.trip_id for informed in alert.informed_entity}
    return {
        "alert_id": entity.id,
        "header": next(english, ""),
        "routes": ",".join(sorted(routes - {""})),
        "trips": len(trips - {""}),
        "feed": feed_name,
        "last_seen": utc_time(feed_time),
    }


# ---------------------------------------------------------------------------------------------
# Agregasi satu micro-batch
# ---------------------------------------------------------------------------------------------

@dataclass
class MinuteDelay:
    """Agregat satu menit × rute × arah. Urutan field = urutan kolom elt.gtfs_delay_minute."""
    observations: int = 0          # kereta yang teramati
    delay_observations: int = 0    # yang keterlambatannya bisa dihitung
    late_observations: int = 0     # yang terlambat lebih dari LATE_SECONDS
    sum_delay_s: float = 0.0
    max_delay_s: float | None = None
    stopped_at: int = 0            # kereta yang sedang berhenti di stasiun

    def add(self, delay: float | None) -> None:
        self.observations += 1
        if delay is None:
            return
        self.delay_observations += 1
        if delay > LATE_SECONDS:
            self.late_observations += 1
        self.sum_delay_s += delay
        self.max_delay_s = delay if self.max_delay_s is None else max(self.max_delay_s, delay)


@dataclass
class HourDelay:
    """Agregat satu jam × stasiun × rute. Urutan field = urutan kolom elt.gtfs_delay_hourly."""
    observations: int = 0
    delay_observations: int = 0
    sum_delay_s: float = 0.0

    def add(self, delay: float | None) -> None:
        self.observations += 1
        if delay is None:
            return
        self.delay_observations += 1
        self.sum_delay_s += delay


def aggregate(messages) -> dict:
    """Transform satu micro-batch: men-decode snapshot mentah (nama feed, bytes) lalu mengagregasinya.

    Mengembalikan baris silver (observasi, kedatangan, gangguan) dan agregat gold (menit, jam).
    """
    per_minute = defaultdict(MinuteDelay)  # (menit, rute, arah) -> MinuteDelay
    per_hour = defaultdict(HourDelay)      # (jam, stasiun, rute) -> HourDelay
    observations: list[Observation] = []
    arrivals, alerts = {}, {}              # id -> catatan terbaru
    feed_times, skipped = [], 0

    for feed_name, value in messages:
        if isinstance(feed_name, bytes):
            feed_name = feed_name.decode()
        for kind, record in decode(value, feed_name or ""):
            if kind == "obs":
                observations.append(record)
                hour = record.minute.replace(minute=0)
                per_minute[(record.minute, record.route_id, record.direction)].add(record.delay_s)
                per_hour[(hour, record.stop, record.route_id)].add(record.delay_s)
            elif kind == "stopped":
                minute_key = (record.minute, record.route_id, record.direction)
                per_minute[minute_key].stopped_at += record.count
            elif kind == "arrival":
                arrivals[record["arrival_id"]] = record
            elif kind == "alert":
                alerts[record["alert_id"]] = record
            elif kind == "snapshot":
                feed_times.append(record[1])
            else:  # "duplicate"
                skipped += 1

    if feed_times:
        prune_trip_state(max(feed_times))
    return {
        "observations": observations,
        "minute": per_minute,
        "hour": per_hour,
        "arrivals": list(arrivals.values()),
        "alerts": list(alerts.values()),
        "feed_times": feed_times,
        "skipped": skipped,
    }


def as_rows(aggregates: dict) -> list[tuple]:
    """{kunci: agregat} → baris tabel PostgreSQL (kolom kunci, lalu kolom agregat)."""
    return [(*key, *astuple(values)) for key, values in aggregates.items()]
