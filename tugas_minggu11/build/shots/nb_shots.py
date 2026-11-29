"""Screenshots of the executed notebook (rendered to HTML).
Usage: python nb_shots.py <executed.html> [out_dir]   (out_dir defaults to tugas_minggu11/screenshots)"""
import sys
from pathlib import Path

import shots

HTML = Path(sys.argv[1])
OUT = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(__file__).resolve().parents[2] / "screenshots"
OUT.mkdir(parents=True, exist_ok=True)
O = lambda marker: (marker, "out")

SPECS = {
    "01_extract.png": [[O("server = server_fingerprints()")], [O("days_to_extract, removed_days = plan_days(")],
                       [O("extracted = extract(days_to_extract, server)")]],
    "02_initial_check.png": [[O("n_rows = duck_value")], [O("Contoh 5 baris data hasil ekstraksi")],
                             [O('dup_keys = count_duplicates(KEY_COLUMNS, "landing")')], [O("summary_before = {")]],
    "03_load.png": [[O("bucket_info = s3.head_bucket")], [O("files_loaded = load_raw(")], [O("load_check = pd.Series")],
                    [O("Contoh 5 baris data mentah yang dibaca kembali dari MinIO")]],
    "05_inspection.png": [[O("monthly_violations = violations_by_month()")], [O("check_blocking(violations)")]],
    "06_transform.png": [[O("built = transform(months_to_transform)")], [O("Contoh data bersih dengan fitur turunan")]],
    "07_validation.png": [[O("validation = validate(after")], [O("comparison = pd.DataFrame.from_dict")]],
    "08_save.png": [[O("written = publish(built, monthly_violations)")], [O("layers = lake_layers()")],
                    [O("consistency = pd.DataFrame([compare_fact")]],
    "09_raw_preserved.png": [[O("raw_after = check_raw_storage()")], [O('transformed_csv = OUTPUT / "transformed_dataset.csv"')]],
    "12_stream_extract.png": [[O("messages = read_messages(prime_start, window_end)")], [O("summary_stream = pd.Series")]],
    "13_stream_load.png": [[O("static_files = pg_frame(")], [O("bronze_objects = list_objects(")],
                           [O("Struktur data mentah GTFS-RT di bronze")], [O("kafka_md5 = {")]],
    "14_stream_transform.png": [[O("agg = gt.aggregate(window)")], [O("validation_stream = {")],
                                [O("comparison_stream = pd.DataFrame")]],
    "15_stream_consistency.png": [[O("consistency_stream = (")]],
    "18_pipeline_run.png": [[O("second = run_elt(force_days=1)")], [O("run_log = pg_frame")],
                            [O("order_check = pg_frame")], [O("refreshed_day = dt.date")]],
    "20_tests.png": [[O("test_table = pd.DataFrame(tests")], [O("row_flow = pd.DataFrame")], [O("approach = pd.DataFrame")],
                     [O("Jumlah uji: {len(test_table)}")]],
    "21_stream_tests.png": [[O("integration_stream = pd.Series")], [O("stream_test_table = pd.DataFrame")],
                            [O("stream_row_flow = pd.DataFrame")], [O("all_tests = pd.concat")]],
}
WIDE = {"02_initial_check.png": 1720, "03_load.png": 1720, "06_transform.png": 1720, "13_stream_load.png": 1500}
for name, groups in SPECS.items():
    shots.notebook(HTML, OUT / name, groups, width=WIDE.get(name, 1180))
shots.close()
