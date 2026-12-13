"""Rebuild the editable final report and its PDF from the frozen study evidence."""

import argparse
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from tubes_document import Manuscript, NAME, ROOT, link, rich
from tubes_plots import render as render_plots

BASE = ROOT / "tubes"
EVIDENCE = BASE / "evidence"
FIG = BASE / "figures"
BENCH = BASE / "benchmark"
SHOTS = BASE / "superset/evidence"
REPO = "https://github.com/fxrdhan/mta-subway-bigdata"
DASHBOARD = "https://superset.ismilelab-telu.com/superset/dashboard/mta-nyc-ridership/"


def rows(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def num(value, digits=0):
    return f"{float(value):,.{digits}f}".translate(str.maketrans(".,", ",."))


def introduction(d):
    d.chapter(1, "PENDAHULUAN")
    d.sub("1.1 Latar Belakang")
    d.para(
        "Pada Januari 2026, jaringan Metropolitan Transportation Authority (MTA) di New York mencatat 101,90 juta perjalanan. Angka ini turun menjadi 96,64 juta pada Februari. Jika hanya melihat kedua total tersebut, pengelola dapat menyimpulkan bahwa beban pelayanan berkurang. Padahal, Februari memiliki tiga hari lebih sedikit. Ketika dihitung per hari, jumlah perjalanan justru meningkat dari 3,29 juta menjadi 3,45 juta."
    )
    d.para(
        "Perbedaan cara menghitung juga memengaruhi penilaian kondisi di stasiun. Hujan pada jam sibuk hari kerja, misalnya, perlu dibandingkan dengan kondisi kering pada jam dan jenis hari yang sama. Demikian pula, jumlah penumpang saat kereta terlambat perlu dibandingkan dengan kondisi di kompleks stasiun yang sama."
    )
    d.para(
        "Pada tugas Minggu 10 dan 11, Kelompok Smile mengolah data penumpang secara berkala dan menerima informasi operasi kereta melalui aliran data waktu nyata. Untuk meneliti Januari dan Februari 2026, kami menggunakan arsip historis kedatangan kereta. Dengan demikian, pengamatan layanan dan jumlah penumpang mengacu pada periode yang sama. Data cuaca ERA5 melengkapi kedua sumber itu."
    )
    d.sub("1.2 Tujuan Penelitian")
    d.para(
        "Penelitian ini bertujuan menjelaskan perubahan volume penumpang menurut waktu, wilayah, cuaca, dan keterlambatan kereta. Dari sisi rekayasa data, kami menguji apakah pemindahan proses transformasi ke PostgreSQL mengubah hasil analisis serta berapa waktu, memori, dan ruang penyimpanan yang dibutuhkan oleh masing-masing pendekatan."
    )

    d.sub("1.3 Ruang Lingkup dan Indikator Pengukuran", new=True)
    d.para(
        "Pengamatan mencakup 59 hari, sejak 1 Januari hingga 28 Februari 2026, di lima wilayah administratif New York. Data MTA mencakup 428 kompleks, termasuk dua terminal trem. Seluruh tanggal layanan dan jam yang ditampilkan pada dasbor mengikuti waktu setempat di New York."
    )
    d.para(
        "Satu orang dapat melakukan beberapa perjalanan selama periode penelitian. Karena itu, istilah penumpang dalam analisis ini merujuk pada jumlah perjalanan masuk yang dicatat MTA. Perpindahan penumpang sudah termasuk dalam jumlah tersebut. Menambahkan perpindahan ke total perjalanan akan menghasilkan penghitungan ganda."
    )
    d.table(
        "Indikator dan dasar perbandingan",
        [26, 41, 33],
        ["Indikator", "Cara menghitung", "Kegunaan"],
        [
            [
                "Volume perjalanan",
                "Jumlah nilai ridership pada periode terpilih.",
                "Menilai beban total jaringan dan kompleks.",
            ],
            [
                "Rata-rata harian",
                "Total perjalanan dibagi jumlah hari pengamatan.",
                "Membandingkan bulan yang panjangnya berbeda.",
            ],
            [
                "Pangsa OMNY",
                "Perjalanan dengan OMNY dibagi seluruh perjalanan terpilih.",
                "Menjelaskan komposisi metode pembayaran.",
            ],
            [
                "Volume saat hujan",
                "Jumlah perjalanan dibagi jumlah jam unik pada tiap kondisi.",
                "Membandingkan jam dan jenis hari yang sama.",
            ],
            [
                "Keterlambatan",
                "Bandingkan volume pada jam dengan kereta terlambat dan rata-rata acuannya.",
                "Mengendalikan perbedaan lokasi, jam, jenis hari, dan cuaca.",
            ],
        ],
    )
    d.para(
        "Kedua pendekatan menggunakan salinan data yang sama. Pada *Extract, Transform, Load* (ETL), aplikasi mengolah data sebelum memuatnya ke PostgreSQL. Pada *Extract, Load, Transform* (ELT), PostgreSQL menerima data mentah terlebih dahulu dan menjalankan transformasi dengan SQL."
    )
    d.para(
        "Analisis bersifat deskriptif. Dua bulan pengamatan pada musim dingin belum mewakili satu tahun. Hubungan yang terlihat antara kondisi layanan, cuaca, dan penumpang juga dapat dipengaruhi hari libur, perubahan jadwal, serta kegiatan di sekitar stasiun."
    )


def sources(d):
    d.chapter(2, "DATA DAN ARSITEKTUR SISTEM")
    d.sub("2.1 Sumber dan Karakteristik Data")
    d.para(
        "Ketiga sumber memiliki tingkat rincian yang berbeda. MTA mencatat perjalanan menurut kategori tarif, ERA5 mencatat cuaca setiap jam, sedangkan jurnal kereta mencatat estimasi kedatangan di peron. Tabel 2.1 memperlihatkan ukuran data sebelum pengolahan."
    )
    d.table(
        "Sumber data untuk Januari dan Februari 2026",
        [24, 22, 32, 22],
        ["Sumber", "Format", "Unit pengamatan", "Jumlah"],
        [
            [
                "MTA Subway Hourly Ridership [1]",
                "CSV terkompresi",
                "Jam, kompleks, metode pembayaran, dan tarif",
                "3.517.710 baris, 12 kolom",
            ],
            [
                "ERA5 melalui Open-Meteo [2, 3]",
                "JSON",
                "Cuaca per jam pada satu titik acuan",
                "1.440 jam, 6 atribut",
            ],
            ["Subway Data NYC [4]", "Arsip CSV", "Perjalanan kereta", "459.450 catatan"],
            ["Subway Data NYC [4]", "Arsip CSV", "Pemberhentian kereta di peron", "12.392.022 catatan"],
        ],
    )
    d.para(
        "MTA menyediakan waktu masuk, nama dan kode kompleks, wilayah, metode pembayaran, jenis tarif, jumlah perjalanan, perpindahan, dan lokasi. Dalam dua bulan ini, 12 pasangan metode pembayaran dan kelas tarif ditemukan. Seluruh kolom pada data penumpang dan cuaca terisi."
    )
    d.para(
        "Data cuaca berasal dari satu titik acuan di sekitar Central Park. Variabelnya meliputi waktu, suhu, kode cuaca, presipitasi, hujan, dan salju. Setiap kompleks pada jam yang sama menerima pengamatan cuaca yang sama. Akibatnya, hujan lokal di satu wilayah dapat luput dari pengamatan."
    )
    d.para(
        "ERA5 diperoleh melalui Open-Meteo dengan atribusi CC BY 4.0 [2, 3, 7]. Metadata MTA yang disimpan tidak mencantumkan lisensi secara eksplisit. Penggunaan ulang mengikuti ketentuan portal data dan penyedia arsip terkait. Seluruh baris berasal dari sumber yang dicatat dalam manifes."
    )

    d.sub("2.2 Pencocokan Perjalanan, Peron, dan Waktu", new=True)
    d.para(
        "Arsip GTFS Realtime (GTFS-RT) menyimpan jejak estimasi perjalanan. Untuk mengetahui apakah sebuah kereta terlambat, kami masih membutuhkan waktu kedatangan yang direncanakan. Jadwal GTFS Static terbitan 5 Desember 2025 berlaku sejak 8 Desember 2025 sampai 16 Mei 2026 [5]. Peta stasiun MTA menghubungkan kode peron dengan identitas kompleks [6]."
    )
    d.para(
        "Kami membaca 61 jurnal harian untuk mencakup perjalanan yang melintasi tengah malam. Tambahan satu hari di setiap sisi periode membantu pencocokan jadwal. Perhitungan volume tetap dibatasi pada 59 hari pengamatan. Perubahan kode peron sejak tanggal perjalanan dapat mengurangi jumlah catatan yang berhasil dipetakan."
    )
    d.picture(FIG / "01-waktu.png", "Penyelarasan jam layanan dan cuaca pada 12 Januari 2026")
    d.para(
        "Suhu mewakili kondisi pada awal jam, sedangkan curah hujan dilaporkan untuk interval yang baru berakhir. Sebelum penggabungan, nilai akumulasi dari jam berikutnya dipasangkan dengan awal interval. Setelah penyesuaian ini tersedia 1.439 pasangan waktu. Sebanyak 1.416 jam berada dalam periode analisis."
    )
    d.para(
        "Kunci waktu dalam gudang data menggunakan UTC. Tanggal layanan, jenis hari, dan jam lokal diturunkan dengan zona ~America/New_York~. Dengan aturan ini, perjalanan pukul 23.00 tetap masuk ke tanggal setempat walaupun tanggal UTC sudah berganti."
    )

    d.sub("2.3 Arsitektur Pengolahan dan Penyajian Data", new=True)
    d.para(
        "Gambar 2.2 memperlihatkan aliran dari sumber sampai dasbor. Kedua jalur berbagi berkas masukan yang sama. Pemisahan dimulai saat data siap diproses. Di akhir proses, kunci dan nilai hasil kedua jalur diperiksa sebelum hasil dipakai untuk analisis."
    )
    d.picture(FIG / "02-arsitektur.png", "Arsitektur ETL dan ELT untuk tiga sumber data")
    d.para(
        "Jalur ETL menggunakan Python, DuckDB, dan PyArrow [9, 10] untuk membersihkan serta menggabungkan data. Hasilnya disimpan sementara sebagai Parquet. Pada jalur ELT, data mentah masuk langsung ke PostgreSQL. Transformasi berlangsung di dalam basis data tanpa berkas Parquet perantara [8]."
    )
    d.para(
        "Apache Superset membaca hasil ELT melalui tiga tampilan agregat [11]. Aplikasi Streamlit dan aliran GTFS-RT langsung tetap berfungsi sebagai bagian dari tugas mingguan. Eksperimen ini memakai arsip tetap agar perubahan pada sumber langsung tidak memengaruhi perbandingan."
    )


def pipelines(d, plots):
    d.chapter(3, "IMPLEMENTASI ETL DAN ELT")
    d.sub("3.1 Ekstraksi dan Pemeriksaan Berkas")
    log = rows(EVIDENCE / "extract.csv")[:2]
    d.para(
        "Pengambilan data MTA dilakukan per tanggal dan per halaman untuk mengendalikan ukuran respons. Ketika layanan membatasi permintaan, program mengulangi pengambilan. Berkas CSV dikompresi dengan gzip tanpa mengubah nilai atau nama kolom. Respons JSON untuk ERA5 disimpan utuh."
    )
    d.table(
        "Hasil ekstraksi MTA dan ERA5 pada 11 Desember 2026",
        [29, 36, 35],
        ["Atribut", "MTA", "ERA5"],
        [
            ["Fungsi Python", "extract_etl_source1()", "extract_etl_source2()"],
            ["Format", "CSV gzip", "JSON"],
            *[
                [label, *[num(r[key], prec) for r in log]]
                for label, key, prec in [
                    ("Baris atau jam", "rows", 0),
                    ("Kolom", "columns", 0),
                    ("Ukuran (byte)", "bytes", 0),
                    ("Waktu (detik)", "elapsed_s", 3),
                ]
            ],
            ["Status", *[r["status"] for r in log]],
        ],
        (1, 2),
    )
    d.para(
        "Setiap manifes memuat nama berkas, ukuran, dan nilai SHA-256. Proses pemulihan memeriksa daftar anggota arsip serta isi berkas sebelum menempatkannya di direktori kerja. Pemeriksaan ini mencegah satu jalur memakai revisi data yang berbeda dari jalur lainnya."
    )
    d.para(
        "Tabel 3.1 memuat durasi pengunduhan MTA dan ERA5 yang tercatat saat ekstraksi. Untuk GTFS-RT, waktu unduh pertama tidak tersedia. Kami mencatat waktu pembacaan dan penguraian setiap berkas lokal secara terpisah agar angka tersebut tidak disalahartikan sebagai waktu akses jaringan."
    )
    d.para(
        "Kedua arsip bersama-sama memuat 125 berkas, termasuk manifes. Pengujian dari salinan repositori yang bersih memeriksa seluruh berkas ini sebelum menjalankan bagian tugas besar pada kedua *notebook* Jupyter."
    )

    d.sub("3.2 Pembersihan dan Standardisasi Data", new=True)
    d.part("3.2.1 Pemeriksaan Duplikasi dan Nilai Kosong")
    d.para(
        "Kunci data penumpang terdiri atas jam, kompleks, metode pembayaran, dan kategori tarif. Keempat kolom tersebut tidak memiliki kombinasi berulang. Pada jurnal kereta, catatan perjalanan dapat muncul di dua arsip harian. Kombinasi identitas perjalanan, waktu awal, rute, dan arah digunakan untuk mengenali salinan yang sama."
    )
    d.table(
        "Perubahan jumlah catatan pada setiap tahap pembersihan",
        [34, 18, 18, 30],
        ["Tahap", "Masuk", "Keluar", "Keputusan"],
        [
            ["Identitas perjalanan", "459.450", "459.389", "Satukan kunci yang sama."],
            ["Kelengkapan dua waktu", "12.392.022", "12.035.326", "Sisihkan waktu kosong."],
            ["Selisih waktu maksimal 120 detik", "12.035.326", "11.348.695", "Sisihkan estimasi lama."],
            [
                "Perjalanan dan peron",
                "11.348.695",
                "11.348.688",
                "Satukan estimasi identik dan sisihkan konflik.",
            ],
        ],
        (1, 2),
    )
    d.para(
        "Pada jurnal pemberhentian, 216.200 baris tidak memiliki estimasi waktu tiba dan 140.619 baris tidak memiliki waktu penanda akhir. Kedua kondisi terjadi bersamaan pada 123 baris. Dengan memperhitungkan irisan itu, jumlah baris yang dikeluarkan mencapai 356.696. Mengisi waktu tersebut dengan rata-rata berisiko mengubah status keterlambatan."
    )
    missing = [
        x
        for x in rows(EVIDENCE / "missing.csv")
        if x["source"] == "rt_stop_times" and x["column"] in ("arrival_time", "marked_past")
    ]
    d.table(
        "Proporsi nilai kosong pada kolom penentu waktu",
        [40, 20, 20, 20],
        ["Kolom", "Kosong", "Sebelum", "Sesudah"],
        [
            [x["column"], num(x["missing_raw"]), num(x["pct_raw"], 3) + "%", num(x["pct_retained"], 3) + "%"]
            for x in missing
        ],
        (1, 2, 3),
    )
    d.para(
        "Profil lengkap mencakup 76 kolom sumber. Nama kolom mengikuti pola *snake_case*. Angka perjalanan harus bernilai bulat, sedangkan kode kompleks disimpan sebagai teks agar kode nonnumerik tetap valid. Kolom opsional yang tidak menentukan pencocokan peron dapat tetap kosong."
    )

    d.part("3.2.2 Pencocokan Jadwal dan Penentuan Keterlambatan", new=True)
    d.para(
        "Jurnal mencatat estimasi kedatangan terakhir sebelum peron menghilang dari pembaruan. Kami menerima estimasi yang berjarak paling lama 120 detik dari penanda akhir. Batas ini menyaring perkiraan yang sudah lama. Status terlambat baru dapat ditentukan setelah kami menemukan jadwal yang sesuai."
    )
    d.picture(FIG / "03-jadwal.png", "Dari estimasi kedatangan ke status keterlambatan")
    d.para(
        "Kami menerapkan kalender layanan beserta pengecualiannya, lalu mencari satu perjalanan dengan rute, arah, dan waktu mulai yang sama. Pada perjalanan itu, waktu tiba terjadwal harus unik untuk peron yang diamati. Jadwal pukul 25.00 berarti pukul 01.00 pada hari berikutnya."
    )
    d.para(
        "Sebagai ilustrasi, untuk jadwal pukul 08.00.00, estimasi pukul 08.05.00 masih berada pada ambang lima menit. Estimasi pukul 08.05.01 sudah termasuk terlambat. Selisih di luar rentang tiga jam ke kedua arah dikeluarkan dari perhitungan rasio karena pasangan waktunya meragukan."
    )
    d.para(
        "Sebanyak 8.592.746 estimasi dapat dibandingkan dengan jadwal. Angka ini menghitung kedatangan di peron. Satu perjalanan kereta dapat menyumbang beberapa pengamatan karena melewati banyak peron."
    )

    d.part("3.2.3 Penanganan Pencilan", new=True)
    iqr = json.loads((EVIDENCE / "iqr.json").read_text())
    d.para(
        "Jumlah perjalanan per kompleks per jam berkisar dari 1 hingga 22.755, dengan median 125. Kompleks yang melayani banyak jalur dapat mencatat volume jauh di atas median. Kami menggunakan rentang antarkuartil atau *interquartile range* (IQR) untuk mengenali jam yang perlu ditinjau lebih lanjut."
    )
    d.table(
        "Penentuan batas pencilan volume penumpang",
        [38, 35, 27],
        ["Ukuran", "Perhitungan", "Hasil"],
        [
            ["IQR", "345 − 35", "310"],
            ["Batas bawah", "35 − 1,5 × 310", num(iqr["lower"])],
            ["Batas atas", "345 + 1,5 × 310", num(iqr["upper"])],
            [
                "Proporsi pencilan",
                f"{num(iqr['flags'])} / {num(iqr['station_hours'])}",
                num(100 * iqr["flags"] / iqr["station_hours"], 2) + "%",
            ],
        ],
        (2,),
    )
    d.para(
        "Sebanyak 56.619 pengamatan melampaui batas atas. Kami memberi tanda pada kolom ~is_outlier~ dan mempertahankan nilai asli. Menghapus pengamatan tersebut akan mengurangi bobot kompleks yang paling ramai dalam perbandingan antarwilayah."
    )
    d.picture(plots / "04-iqr.png", "Sebaran volume sebelum dan sesudah penandaan pencilan")
    d.para(
        "Gambar 3.2 memakai skala logaritmik. Kotak membentang dari 35 sampai 345 perjalanan, dengan median 125. Garis putus-putus menandai batas atas 810 perjalanan. Titik di sebelah kanannya menunjukkan pencilan. Rata-rata tetap 332,19 perjalanan per kompleks per jam dan total tetap 198.535.658 perjalanan."
    )

    d.sub("3.3 Penggabungan dan Pembentukan Fitur", new=True)
    d.para(
        "Seluruh 3.517.710 catatan tarif memperoleh pasangan cuaca melalui ~LEFT JOIN~ pada jam UTC. Sebelum menggabungkan data kereta, kami menjumlahkan perjalanan seluruh tarif per kompleks dan jam agar satu kedatangan tidak dihitung berulang kali."
    )
    d.picture(FIG / "05-cakupan.png", "Cakupan jadwal pada fakta kompleks per jam")
    d.para(
        "Dari 597.660 kombinasi kompleks dan jam, 591.607 memiliki pengamatan kedatangan dan 564.788 memiliki pasangan jadwal yang dapat dinilai. Sebanyak 6.053 kombinasi tanpa kedatangan dan 26.819 tanpa jadwal yang cocok memiliki rasio kosong. Nilai nol berarti jadwal dapat dinilai dan tidak ada kereta terlambat."
    )
    d.table(
        "Dua belas fitur pada tingkat kompleks dan jam",
        [36, 32, 32],
        ["Kolom fitur", "Aturan", "Tujuan"],
        [
            [
                "ridership_norm, transfers_norm",
                "Normalisasi minimum dan maksimum ke rentang 0–1.",
                "Membandingkan ukuran dengan skala berbeda.",
            ],
            ["is_outlier", "Di luar batas IQR.", "Menandai lonjakan volume."],
            [
                "is_weekend, is_commute",
                "Sabtu atau Minggu serta jam mulai 07–09 dan 16–18.",
                "Memisahkan pola mingguan dan jam komuter.",
            ],
            [
                "weather_rain, weather_snow_only, weather_other",
                "Hujan, salju tanpa hujan, atau keduanya nol.",
                "Menyandikan kategori cuaca tanpa urutan.",
            ],
            [
                "transfer_share, late_share",
                "Transfer per perjalanan dan keterlambatan per jadwal yang cocok.",
                "Mengukur proporsi dengan penyebut yang sesuai.",
            ],
            [
                "has_arrival, has_schedule",
                "Tersedia kedatangan dan pasangan jadwal.",
                "Membedakan data kosong dari nol kejadian.",
            ],
        ],
    )
    d.para(
        "Untuk normalisasi, nilai minimum dikurangkan dari setiap nilai, lalu hasilnya dibagi rentang data. Jika rentangnya nol, pembagi diganti dengan satu. Ketiga indikator cuaca menggunakan pengodean *one-hot*. Pada dasbor, kategori kering juga mensyaratkan presipitasi nol."
    )

    d.sub("3.4 Desain dan Pemuatan Gudang Data", new=True)
    d.para(
        "Skema ETL dan ELT memiliki struktur yang sama. Fakta detail mempertahankan informasi pembayaran dan tarif. Fakta per jam memuat kondisi layanan setelah volume dijumlahkan untuk satu kompleks. Keduanya terhubung ke dimensi tanggal dan stasiun seperti pada Gambar 3.4."
    )
    d.picture(FIG / "06-erd.png", "Diagram hubungan entitas pada masing-masing skema")
    d.para(
        "Kunci primer fakta detail terdiri atas ~transit_hour_utc~, ~station_complex_id~, ~payment_method~, dan ~fare_class_category~. Tiga kunci asing mengacu pada tanggal, kompleks, dan pasangan metode pembayaran dengan kelas tarif. Pada fakta per jam, cukup digunakan dua kolom pertama sebagai kunci. Tabel fitur menggunakan kunci yang sama untuk menjaga hubungan satu ke satu."
    )
    d.para(
        "Jalur ETL menggunakan perintah ~COPY~ untuk memuat hasil pengolahan ke skema ~tubes_etl~. Saat masukan yang sama diproses ulang, program memeriksa identitas masukan dan hasil tersimpan untuk mencegah duplikasi."
    )

    d.sub("3.5 Transformasi SQL dan Pencatatan Pemuatan", new=True)
    d.para(
        "Pada jalur ELT, PostgreSQL menerima CSV, respons JSON, dan isi jurnal kereta sebelum melakukan pembersihan. Setiap baris mentah memuat nama berkas asal dan waktu pemuatan pada kolom ~_source_file~ dan ~_loaded_at~. Tabel 3.6 menunjukkan tugas setiap lapisan."
    )
    d.table(
        "Tahapan pemrosesan ELT di PostgreSQL",
        [26, 40, 34],
        ["Skema", "Proses", "Contoh hasil"],
        [
            [
                "tubes_elt_raw",
                "Menyalin masukan asli dan menyimpan metadata asal.",
                "3.517.710 baris MTA dan satu respons JSON cuaca.",
            ],
            [
                "tubes_elt_staging",
                "Mengubah tipe, menyelaraskan waktu, dan mencocokkan jadwal.",
                "1.416 jam cuaca dan 620.824 kombinasi kompleks dan jam layanan.",
            ],
            [
                "tubes_elt_mart",
                "Membentuk dimensi, fakta, fitur, dan agregat.",
                "597.660 kombinasi kompleks dan jam dengan volume penumpang.",
            ],
        ],
    )
    d.para(
        "Dari 620.824 kombinasi kompleks dan jam layanan di *staging*, sebanyak 29.217 tidak memiliki catatan penumpang. Hanya 591.607 yang dapat dipasangkan dengan volume perjalanan."
    )
    d.picture(FIG / "07-audit.png", "Pencatatan pemuatan lapisan ELT di PostgreSQL")
    d.para(
        "Garis putus-putus pada Gambar 3.5 menunjukkan pencatatan ke ~meta.load_log~. Satu pasangan uji skala penuh menghasilkan 199 entri. Seluruh pengulangan yang sah menghasilkan 1.614 entri."
    )
    d.para(
        "Jika transaksi gagal, PostgreSQL membatalkan perubahan beserta catatan pemuatan dalam transaksi tersebut. Pesan kegagalan tersedia pada log proses. Pemisahan ini menjaga agar tabel audit hanya memuat hasil yang berhasil disimpan."
    )

    d.sub("3.6 Validasi Kualitas dan Kesetaraan Hasil", new=True)
    checks = rows(EVIDENCE / "quality.csv")
    lookup = {(q["pipeline"], q["phase"], q["rule"]): num(q["violations"]) for q in checks}
    rules = [
        ("uniqueness", "Keunikan", "Kunci perjalanan berlebih"),
        ("null", "Kelengkapan", "Baris tanpa waktu wajib"),
        ("range", "Rentang", "Selisih di atas 120 detik"),
        ("datatype", "Tipe data", "Gagal mengubah tipe waktu"),
        ("referential", "Referensi", "Peron di luar peta"),
        ("distribution", "Distribusi", "Selisih jumlah atau total"),
    ]
    d.para(
        "Diagnosis awal menilai data sumber. Pemeriksaan akhir menilai fakta dan fitur yang telah dimuat. Kedua tahap memakai unit yang sesuai dengan objeknya. Sebagai contoh, pemeriksaan keunikan dimulai dari perjalanan kereta dan berakhir pada kunci primer tabel hasil."
    )
    d.table(
        "Jumlah pelanggaran sebelum dan sesudah pengolahan",
        [20, 34, 18, 14, 14],
        ["Aturan", "Diagnosis awal", "Sebelum", "ETL akhir", "ELT akhir"],
        [
            [
                name,
                label,
                lookup["ETL", "before", key],
                lookup["ETL", "after", key],
                lookup["ELT", "after", key],
            ]
            for key, name, label in rules
        ],
        (2, 3, 4),
    )
    d.para(
        "Kedua jalur memberikan angka awal yang sama. Masalah pada satu baris dapat masuk ke beberapa aturan. Oleh karena itu, jumlah pada kolom sebelum pengolahan tidak dapat dijumlahkan untuk memperkirakan banyaknya baris yang dikeluarkan."
    )
    d.para(
        "Pada tahap akhir, program mengecek keunikan kunci, kelengkapan kolom wajib, rentang nilai, kesesuaian 60 nama dan tipe kolom, serta hubungan antartabel. Pemeriksaan distribusi memastikan bahwa jumlah baris detail, total perjalanan, dan total perpindahan tetap sesuai dengan sumber. Pelanggaran pada satu aturan akhir membatalkan proses."
    )
    d.para(
        "Terakhir, kami memasangkan setiap baris ETL dengan baris ELT menggunakan kunci primer. Seluruh nilai pada 19 kolom detail, 15 kolom fakta per jam, dan 14 kolom fitur dibandingkan. Pemeriksaan per baris dapat menemukan pertukaran nilai antarstasiun sekalipun jumlah perjalanan seluruh kota tetap sama."
    )


def analysis(d, plots):
    def query(number):
        (path,) = (EVIDENCE / "analysis").glob(f"{number:02d}_*.csv")
        return rows(path)

    d.chapter(4, "HASIL DAN PEMBAHASAN")
    d.sub("4.1 Pemeriksaan Hasil Pemuatan")
    d.para(
        "Kami menjalankan delapan kueri SQL pada hasil ELT. Dua kueri pertama memeriksa konsistensi gudang data sebelum enam kueri berikutnya digunakan untuk membandingkan volume perjalanan. Skrip dan keluaran CSV tersedia di repositori [12] dan lampiran digital."
    )
    d.part("4.1.1 Kesesuaian Jumlah Baris dengan Log")
    d.para(
        "Kueri 01 menghitung baris setiap tabel dan mencocokkannya dengan jumlah yang dicatat saat pemuatan. Selisih pada keenam tabel bernilai nol. Tabel fakta per jam dan tabel fitur juga memiliki jumlah baris yang sama."
    )
    d.table(
        "Jumlah baris fisik dan catatan pemuatan",
        [38, 23, 23, 16],
        ["Tabel", "Baris fisik", "Baris pada log", "Selisih"],
        [
            [x["relation"], num(x["actual_rows"]), num(x["logged_rows"]), num(x["difference"])]
            for x in query(1)
        ],
        (1, 2, 3),
    )
    d.part("4.1.2 Integritas Referensi Dimensi")
    missing = query(2)[0]
    d.para(
        f"Kueri 02 memasangkan {num(missing['details'])} baris detail dengan dimensi tanggal, kompleks, dan tarif melalui tiga operasi ~LEFT JOIN~. Penggunaan gabungan ini mempertahankan baris fakta yang tidak memiliki pasangan, sehingga kunci yang gagal dipetakan tetap terlihat."
    )
    d.para(
        "Hasil pemeriksaan menunjukkan nol referensi yatim pada ketiga dimensi. Dengan demikian, penyaringan berdasarkan tanggal, wilayah, dan metode pembayaran dapat dilakukan tanpa kehilangan perjalanan akibat kunci dimensi yang tidak dikenal."
    )

    d.sub("4.2 Perubahan Jumlah Perjalanan Antarbulan", new=True)
    by_month = query(3)
    growth = query(5)[1]
    d.para(
        "Kueri 03 mengelompokkan perjalanan menurut bulan layanan. Untuk menghitung rata-rata harian, jumlah perjalanan dibagi banyaknya tanggal berbeda pada setiap bulan. Tabel 4.2 memperlihatkan bahwa perubahan total bulanan dan perubahan rata-rata harian memiliki arah yang berlawanan."
    )
    d.table(
        "Jumlah perjalanan dan perpindahan menurut bulan",
        [29, 30, 28, 13],
        ["Periode", "Perjalanan", "Perpindahan", "Hari"],
        [
            [month, num(x["rides"]), num(x["transfers"]), x["days"]]
            for month, x in zip(["Januari 2026", "Februari 2026"], by_month)
        ],
        (1, 2, 3),
    )
    d.para(
        "Kueri 05 memakai ~LAG~ untuk mengambil nilai Januari. Kami membagi selisih Februari dan Januari dengan nilai Januari, lalu mengalikannya dengan 100% untuk kedua ukuran."
    )
    d.table(
        "Perbandingan perubahan bulanan dan harian",
        [31, 23, 23, 23],
        ["Ukuran", "Januari", "Februari", "Perubahan"],
        [
            [
                "Total perjalanan",
                *[num(x["rides"]) for x in by_month],
                num(growth["total_change_pct"], 2) + "%",
            ],
            [
                "Perjalanan per hari",
                *[num(x["daily_mean"], 2) for x in by_month],
                "+" + num(growth["daily_change_pct"], 2) + "%",
            ],
        ],
        (1, 2, 3),
    )
    d.picture(plots / "08-bulanan.png", "Perubahan total dan rata-rata harian terhadap Januari")
    diff = int(by_month[0]["rides"]) - int(by_month[1]["rides"])
    avg = round(float(by_month[1]["daily_mean"]) - float(by_month[0]["daily_mean"]))
    d.para(
        f"Februari mencatat {num(diff)} perjalanan lebih sedikit daripada Januari. Namun, rata-rata pada satu hari di bulan Februari lebih tinggi sekitar {num(avg)} perjalanan. Selisih tiga hari dalam kalender cukup untuk membalik arah perbandingan pada periode ini."
    )
    d.para(
        "Total bulanan berguna untuk menghitung seluruh perjalanan yang dilayani. Untuk merencanakan jumlah petugas yang dibutuhkan dalam satu hari, rata-rata harian lebih relevan. Penjadwalan per giliran kerja masih memerlukan rincian stasiun, jam, dan jenis hari."
    )

    d.sub("4.3 Peringkat Kompleks Stasiun", new=True)

    def short(x):
        return (
            x["station_complex"]
            .split(" (")[0]
            .replace(
                "Times Sq-42 St/Port Authority Bus Terminal", "Times Sq-42 St / Port Authority Bus Terminal"
            )
        )

    d.para(
        "Kueri 04 mengurutkan kompleks berdasarkan jumlah perjalanan selama dua bulan. Times Sq-42 St dan Port Authority Bus Terminal memimpin dengan 7.051.566 perjalanan. Di 34 St-Penn Station, kode 164 dan 318 membedakan dua kelompok jalur yang memakai nama sama."
    )
    d.picture(plots / "09-peringkat.png", "Sepuluh kompleks dengan perjalanan terbanyak")
    d.para(
        "Delapan posisi teratas berada di Manhattan. Kueri 06 menghitung ulang peringkat di setiap wilayah dengan ~ROW_NUMBER~. Pembagian ini memperlihatkan kompleks yang penting bagi wilayahnya meski tidak termasuk sepuluh besar kota."
    )
    d.table(
        "Kompleks dengan volume tertinggi di setiap wilayah",
        [21, 55, 24],
        ["Wilayah", "Kompleks", "Perjalanan"],
        [[x["borough"], short(x), num(x["rides"])] for x in query(6) if x["pos"] == "1"],
        (2,),
    )
    d.para(
        "Atlantic Av-Barclays Ctr memimpin di Brooklyn dengan 1.702.146 perjalanan. Jika penentuan prioritas hanya mengacu pada peringkat seluruh kota, kebutuhan kompleks tersibuk di Brooklyn, Bronx, dan Staten Island dapat terlewat."
    )

    d.sub("4.4 Perubahan Harian dan Pola Akhir Pekan", new=True)
    d.part("4.4.1 Perubahan Volume pada Akhir Februari")
    d.para(
        "Kueri 07 menjumlahkan perjalanan setiap hari, lalu menghitung rata-rata bergerak dari hari tersebut dan enam hari sebelumnya. Cara ini memberi acuan untuk membedakan perubahan sehari dari pola selama satu minggu."
    )
    d.picture(plots / "10-harian.png", "Volume harian dan rata-rata bergerak, 19–28 Februari")
    d.table(
        "Volume harian dan rata-rata bergerak tujuh hari",
        [34, 30, 36],
        ["Tanggal", "Perjalanan", "Rata-rata tujuh hari"],
        [
            [x["service_date"][-2:] + " Februari 2026", num(x["rides"]), num(x["moving_7d"], 2)]
            for x in reversed(query(7)[:7])
        ],
        (1, 2),
    )
    d.para(
        "Pada 23 Februari, volume turun menjadi 861.364 perjalanan. Nilai ini jauh di bawah rata-rata tujuh hari sebesar 2,96 juta. Dua hari kemudian jumlah perjalanan kembali melampaui empat juta. Data tersebut menunjukkan kapan perubahan terjadi. Penyebabnya masih perlu ditelusuri melalui catatan gangguan atau kondisi setempat."
    )
    d.part("4.4.2 Perbedaan Hari Kerja dan Akhir Pekan", new=True)
    d.para(
        "Perbandingan antarwilayah perlu memperhitungkan besarnya jumlah perjalanan pada hari kerja. Untuk tiap wilayah, kami membagi selisih rata-rata hari kerja dan akhir pekan dengan rata-rata hari kerja di wilayah itu."
    )
    days = query(8)
    d.table(
        "Rata-rata perjalanan per hari menurut wilayah",
        [32, 34, 34],
        ["Wilayah", "Senin–Jumat", "Sabtu–Minggu"],
        [
            [a["borough"], num(a["rides_per_day"], 2), num(b["rides_per_day"], 2)]
            for a, b in zip(days[::2], days[1::2])
        ],
        (1, 2),
    )
    d.picture(plots / "11-wilayah.png", "Penurunan relatif perjalanan harian pada akhir pekan")
    d.para(
        "Kueri 08 menggabungkan dimensi tanggal dan kompleks. Di seluruh wilayah, rata-rata dari 42 hari Senin sampai Jumat melampaui rata-rata dari 17 hari akhir pekan. Hari libur yang jatuh pada Senin sampai Jumat tetap masuk kelompok hari kerja menurut definisi kalender ini."
    )
    d.para(
        "Staten Island mengalami penurunan relatif terbesar, sekitar 66,82%. Dalam jumlah perjalanan, selisih terbesar justru terjadi di Manhattan, sekitar 842 ribu perjalanan per hari. Peringkat ini berubah karena volume awal setiap wilayah berbeda."
    )


def dashboard(d):
    d.sub("4.5 Penyajian dan Pengujian Dasbor Superset", new=True)
    d.part("4.5.1 Indikator Utama dan Distribusi Perjalanan")
    d.para(
        "Dasbor Apache Superset memuat 17 visualisasi dalam empat tab. Tab pertama menampilkan jumlah perjalanan, perpindahan, pangsa OMNY, serta tren harian. Pengguna dapat membaca perubahan dari waktu ke waktu dan memeriksa wilayah yang paling banyak menyumbang perjalanan."
    )
    d.picture(SHOTS / "dashboard-overview.png", "Ringkasan perjalanan dan distribusi volume di Superset")
    d.para(
        "Pada Gambar 4.5, pangsa OMNY mencapai 97,6% dan Manhattan menyumbang 55,6% perjalanan. Kedua persentase memakai pembagi yang sama, tetapi menjelaskan atribut berbeda. Penumpang yang menggunakan OMNY di Manhattan termasuk dalam kedua kelompok."
    )
    d.para(
        "Histogram menghitung banyaknya baris detail dalam setiap rentang volume. Sebanyak 84,7% baris berada pada rentang 0 hingga 49 perjalanan. Persentase itu menunjukkan sebaran catatan tarif, sehingga tidak dapat dibaca sebagai persentase seluruh penumpang."
    )

    d.part("4.5.2 Tren Bulanan dan Pengujian Tiga Filter", new=True)
    d.para(
        "Tab bulanan memperlihatkan perbandingan Januari dan Februari. Untuk menguji interaksi antargrafik, kami menerapkan filter periode, wilayah, lalu metode pembayaran secara bertahap dan mencocokkan hasilnya dengan agregasi SQL."
    )
    d.picture(
        SHOTS / "dashboard-monthly.png", "Tren perjalanan Januari dan Februari 2026", 368, visible_height=0.61
    )
    d.picture(
        SHOTS / "dashboard-filters.png",
        "Kartu indikator setelah ketiga filter diterapkan",
        368,
        visible_height=0.335,
    )
    d.table(
        "Hasil pengujian filter secara kumulatif",
        [40, 24, 23, 13],
        ["Pilihan aktif", "Perjalanan", "Perpindahan", "Hari"],
        [
            ["Seluruh periode", "198.535.658", "10.560.069", "59"],
            ["Februari", "96.638.102", "5.133.125", "28"],
            ["Februari dan Manhattan", "53.591.493", "1.431.366", "28"],
            ["Februari, Manhattan, OMNY", "52.730.522", "1.424.054", "28"],
        ],
        (1, 2, 3),
    )
    d.para(
        "Saat ketiga filter aktif, histogram mencakup 358.472 catatan detail. Volume dari SQL mencapai 52.730.522 perjalanan, sesuai dengan nilai pada dasbor. Kartu perubahan bulanan menampilkan *No data* karena pilihan Februari tidak menyertakan Januari sebagai pembanding. Menghapus filter mengembalikan cakupan menjadi 59 hari."
    )

    d.sub("4.6 Hubungan Cuaca dan Keterlambatan dengan Volume", new=True)
    d.part("4.6.1 Pemilihan Jam Pembanding")
    d.para(
        "Gambar 4.8 memperlihatkan cara memilih jam pembanding. Analisis cuaca memakai volume per jam di seluruh jaringan. Analisis layanan memakai volume per kompleks per jam."
    )
    d.picture(FIG / "12-pembanding.png", "Pemilihan acuan untuk cuaca dan keterlambatan")
    d.para(
        "Untuk cuaca, kami menjumlahkan perjalanan pada setiap jam sebelum menghitung rata-rata. Sebagai contoh, pengamatan hujan pukul 08.00 pada Senin dibandingkan dengan jam kering pukul 08.00 pada hari Senin sampai Jumat. Setiap jam memiliki bobot yang sama."
    )
    d.para(
        "Untuk layanan, kedua sisi harus memiliki jadwal yang dapat dinilai. Setiap jam dengan keterlambatan mendapat satu nilai acuan dari rata-rata jam yang sebanding tanpa keterlambatan. Kami menghitungnya per metode pembayaran agar filter yang sama berlaku pada kedua sisi."
    )
    d.para(
        "Kami menghitung selisih relatif dengan membagi selisih kedua rata-rata dengan nilai acuan. Untuk cuaca, acuannya adalah jam kering. Untuk layanan, acuannya adalah jam tanpa keterlambatan teramati."
    )
    d.part("4.6.2 Perbandingan Jam Hujan dan Kering", new=True)
    d.para(
        "Dari 1.416 jam pengamatan, 76 jam mengalami hujan dan 1.239 jam tergolong kering. Sebanyak 101 jam lain dikeluarkan dari perbandingan. Hujan ditandai oleh nilai curah hujan positif. Kondisi kering mensyaratkan presipitasi dan salju sama-sama nol."
    )
    d.picture(
        SHOTS / "dashboard-weather.png", "Volume perjalanan menurut cuaca, jam lokal, dan jenis hari", 342
    )
    d.table(
        "Perjalanan pada pukul 08.00 hari kerja",
        [52, 24, 24],
        ["Ukuran", "Hujan", "Kering"],
        [["Jumlah jam pengamatan", "2", "37"], ["Rata-rata perjalanan per jam", "337.669", "377.504"]],
        (1, 2),
    )
    d.para(
        "Pada pukul 08.00 hari kerja, rata-rata perjalanan saat hujan lebih rendah sekitar 10,6%. Pembaginya adalah jumlah jam unik agar cuaca yang sama tidak terhitung berulang pada setiap tarif. Hanya ada dua pengamatan hujan pada kelompok ini, sehingga hasilnya belum dapat digeneralisasi ke bulan lain."
    )

    d.part("4.6.3 Perbandingan Jam dengan dan tanpa Keterlambatan", new=True)
    d.para(
        "Suatu jam ditandai bila sedikitnya satu estimasi kedatangan melampaui jadwal lebih dari lima menit. Acuannya adalah rata-rata pada jam tanpa keterlambatan teramati di kompleks, jam lokal, jenis hari, dan kondisi cuaca yang sama. Jam tanpa pembanding dikeluarkan."
    )
    d.picture(
        SHOTS / "dashboard-service.png", "Perjalanan per kompleks pada jam terlambat dan jam acuan", 344
    )
    d.table(
        "Rata-rata perjalanan per kompleks per jam",
        [39, 21, 22, 18],
        ["Filter", "Pasangan", "Terlambat", "Acuan"],
        [
            ["Tanpa filter", "248.158", "394,4", "373,3"],
            ["Februari, Manhattan, OMNY", "37.591", "711,6", "653,4"],
        ],
        (1, 2, 3),
    )
    d.para(
        "Pada 248.158 pasangan, volume rata-rata lebih tinggi 5,65% ketika ada keterlambatan. Jam dengan kereta lebih sering juga berpeluang lebih besar mencatat satu keterlambatan. Selisih ini belum menunjukkan pengaruh sebab akibat. Saat filter tanggal diterapkan, acuan tetap memakai dua bulan untuk menjaga ketersediaan pembanding."
    )


def benchmark(d, plots):
    runs = rows(BENCH / "runs.csv")
    summary = {(r["scale_pct"], r["method"], r["metric"]): r for r in rows(BENCH / "summary.csv")}
    scales = ["25", "50", "75", "100"]

    def avg(method, key="total_s", scale="100", sd=False):
        r = summary[scale, method, key]
        value = num(r["mean"], 2)
        return value + " ± " + num(r["sample_sd"], 2) if sd else value

    pairs = {(r["scale_pct"], r["repeat"], r["method"]) for r in runs}
    if (
        len(runs) != 24
        or len(pairs) != 24
        or any(r["differing_rows"] != "0" or r["rules_passed"] != "6" for r in runs)
    ):
        raise ValueError("Review the experimental results before publishing")
    data = []
    for scale in scales:
        group = [r for r in runs if r["scale_pct"] == scale]
        if len({(r["input_sha256"], r["ridership_total"], r["rows"]) for r in group}) != 1:
            raise ValueError("Unequal results or inputs")
        rec = group[0]
        data.append(
            [
                scale + "%",
                num(rec["rows"]),
                num(rec["station_hours"]),
                num(rec["ridership_total"]),
                rec["differing_rows"],
            ]
        )
    d.chapter(5, "PERBANDINGAN KINERJA ETL DAN ELT")
    d.sub("5.1 Rancangan Eksperimen")
    d.para(
        "Eksperimen mencakup empat skala masukan. Pada setiap skala, ETL dan ELT dijalankan bergantian sebanyak tiga kali pada mesin yang sama. Dua belas pasangan uji menghasilkan 24 pengukuran yang lengkap. Setiap pasangan menggunakan basis data baru dan berkas dengan nilai SHA-256 yang sama."
    )
    d.table(
        "Lingkungan dan pengaturan eksperimen",
        [35, 65],
        ["Komponen", "Konfigurasi"],
        [
            ["Aplikasi pengolah", "macOS, Python 3.13.15, PyArrow 25.0.1, dan DuckDB 1.5.6."],
            ["Basis data", "PostgreSQL 16.14 dalam kontainer Linux dengan batas 4 CPU dan RAM 3 GiB."],
            [
                "Memori PostgreSQL",
                "shared_buffers 128 MiB, work_mem 64 MiB, dan maintenance_work_mem 256 MiB.",
            ],
            [
                "Pengaturan proses",
                "Empat utas komputasi Arrow. JIT dan autovacuum dinonaktifkan. Tingkat WAL minimal.",
            ],
        ],
    )
    d.para(
        "Sampel diambil dari awal urutan berkas MTA dengan jumlah baris dibulatkan ke bawah. Setiap skala memakai data ERA5, jadwal, dan peta yang sama. Rentang jurnal mengikuti tanggal sampel dengan tambahan sehari di setiap sisi. Komposisi hari kerja dan cuaca dapat berubah seiring bertambahnya ukuran sampel."
    )
    d.para(
        "Pencatat waktu dimulai saat masukan lokal dibaca dan berhenti setelah transaksi hasil akhir selesai. Pengunduhan, penyiapan sampel, pengaktifan basis data, pemeriksaan silang, dan penyegaran dasbor dihitung terpisah dari waktu pengolahan."
    )
    d.para(
        "PostgreSQL dijalankan ulang di antara kedua jalur, sedangkan *cache* sistem berkas dipertahankan. Satu gangguan pada Docker memutus pengujian skala 75%. Setelah pemulihan, kedua jalur pada pasangan itu diulang dari awal. Hanya pengukuran lengkap yang masuk perhitungan."
    )

    d.sub("5.2 Waktu, Memori, dan Penyimpanan", new=True)
    d.part("5.2.1 Waktu Eksekusi pada Empat Skala")
    d.para(
        "Tabel 5.2 menyajikan waktu rata-rata beserta simpangan baku sampel dari tiga pengulangan per jalur. Kedua jalur menghasilkan tabel dengan jumlah baris yang sama pada setiap skala."
    )
    d.table(
        "Waktu pemrosesan hingga transaksi selesai",
        [15, 23, 31, 31],
        ["Skala", "Baris detail", "ETL (detik)", "ELT (detik)"],
        [
            [r[0], r[1], avg("ETL", scale=s, sd=True), avg("ELT", scale=s, sd=True)]
            for s, r in zip(scales, data)
        ],
        (0, 1, 2, 3),
    )
    d.picture(plots / "13-waktu-eksekusi.png", "Waktu eksekusi pada empat skala data")
    d.para(
        f"Pada skala penuh, ETL memerlukan {avg('ETL')} detik dan ELT {avg('ELT')} detik. ELT memerlukan waktu 2,66 kali waktu ETL, dengan selisih 112,20 detik."
    )
    d.table(
        "Rata-rata waktu setiap tahap pada skala penuh",
        [32, 17, 33, 18],
        ["Tahap ETL", "Detik", "Tahap ELT", "Detik"],
        [
            [a, avg("ETL", x), b, avg("ELT", y)]
            for a, x, b, y in [
                ("Baca CSV MTA", "extract_s", "Baca dan muat", "load_s"),
                ("Transformasi", "transform_s", "Transformasi awal", "staging_s"),
                ("Pemuatan dan kunci", "load_s", "Pembentukan mart", "mart_s"),
            ]
        ],
        (1, 3),
    )
    d.para(
        "Tahap terlama ETL adalah pemuatan (44,22 detik). Pada ELT, pengolahan awal termasuk pencocokan jurnal, peron, jadwal, dan kalender memakan 117,07 detik. Total waktu mencakup koordinasi antartahap."
    )

    d.part("5.2.2 Memori Puncak Gabungan", new=True)
    d.para(
        "Setiap sekitar 0,2 detik, program menjumlahkan memori fisik proses Python dengan memori anonim dan memori bersama kontainer PostgreSQL. Nilai terbesar dari sampel gabungan menjadi puncak untuk satu eksekusi. Lonjakan yang lebih singkat dari interval pengukuran dapat terlewat."
    )
    d.picture(plots / "14-memori.png", "Memori puncak gabungan pada empat skala data")

    def resource_table(title, metric):
        d.table(
            title,
            [18, 41, 41],
            ["Skala", "ETL", "ELT"],
            [[s + "%", avg("ETL", metric, s, True), avg("ELT", metric, s, True)] for s in scales],
            (0, 1, 2),
        )

    resource_table("Memori puncak gabungan (MiB)", "combined_peak_bytes")
    d.para(
        "Pada data penuh, ELT menggunakan memori puncak sekitar 73,1% lebih rendah. Rata-rata puncak ETL tertinggi justru tercatat pada skala 75%. Pada skala penuh, hasil ketiga pengulangan ETL lebih bervariasi sehingga penurunan rata-rata ini perlu dibaca bersama simpangan bakunya."
    )
    d.para(
        "Pada Gambar 5.1 dan 5.2, lingkaran menunjukkan rata-rata ETL dan kotak menunjukkan rata-rata ELT. Garis vertikal menunjukkan satu simpangan baku sampel di kedua sisi rata-rata. Rentang yang sangat kecil dapat tertutup penanda titik."
    )

    d.part("5.2.3 Penyimpanan PostgreSQL per Lapisan", new=True)
    d.para(
        "Pengukuran penyimpanan mencakup tabel, indeks dan penyimpanan nilai berukuran besar di PostgreSQL. Arsip sumber, log transaksi, dan ruang kerja sementara berada di luar ukuran tersebut."
    )
    d.picture(plots / "15-penyimpanan.png", "Ukuran tabel dan indeks menurut lapisan PostgreSQL")
    resource_table("Ukuran basis data PostgreSQL (MiB)", "postgres_total_bytes")
    d.para(
        "Pada data penuh, PostgreSQL menyimpan 4.190,72 MiB untuk ELT. Angka ini meliputi 2.424,41 MiB data mentah, 628,95 MiB hasil antara, dan 1.137,35 MiB tabel akhir. Selisih kecil pada penjumlahan terjadi karena setiap komponen dibulatkan terpisah."
    )
    d.para(
        "Ukuran mart ETL dan ELT hanya terpaut sekitar 0,40 MiB. Hampir seluruh tambahan ruang ELT berasal dari lapisan *raw* dan *staging*. Di luar PostgreSQL, ETL menghasilkan Parquet sementara sekitar 34,59 MiB pada skala penuh. ELT tidak menggunakan Parquet perantara."
    )

    d.sub("5.3 Kesetaraan Hasil dan Pemilihan Pendekatan", new=True)
    d.para(
        "Kedua pendekatan menghasilkan nilai yang sama pada seluruh pasangan uji. Setiap eksekusi lulus enam pemeriksaan akhir. Tabel 5.6 memperlihatkan hasil per skala. Ukuran sampel yang lebih besar meningkatkan jumlah baris detail dan banyaknya kombinasi kompleks dengan jam layanan."
    )
    d.table(
        "Kesetaraan hasil ETL dan ELT pada setiap skala",
        [14, 22, 21, 26, 17],
        ["Skala", "Baris detail", "Kompleks × jam", "Perjalanan", "Selisih baris"],
        data,
        (0, 1, 2, 3, 4),
    )
    d.para(
        "Dari sisi pemeliharaan, kami menelusuri perubahan yang diperlukan untuk menambah satu indikator jam komuter. Pada ETL, ekspresi perhitungan ditulis di PyArrow. Pada ELT, ekspresi tersebut ditulis dalam SQL. Kedua jalur juga memerlukan satu definisi kolom dan satu perubahan kontrak tipe. Totalnya tiga baris pada tiga berkas per jalur, di luar pengujian dan dokumentasi."
    )
    d.table(
        "Pertimbangan pemilihan pendekatan",
        [25, 37, 38],
        ["Aspek", "ETL", "ELT"],
        [
            [
                "Pengolahan",
                "Pengolahan berkas dengan Python lebih cepat pada data uji.",
                "Transformasi memakai SQL dan memori puncak lebih rendah.",
            ],
            [
                "Penelusuran",
                "Perlu membuka berkas dan manifes sumber.",
                "Data mentah dan hasil antara dapat diperiksa dengan SQL.",
            ],
            ["Penyimpanan", "Basis data menyimpan hasil akhir.", "Setiap lapisan tersimpan di PostgreSQL."],
        ],
    )
    d.para(
        "Untuk pemrosesan ulang arsip yang sama, ETL memberi waktu tunggu lebih singkat. Untuk dasbor yang perlu ditelusuri kembali sampai berkas asal, kami memilih ELT. Penyimpanan tambahan memberi kesempatan untuk memeriksa perubahan data pada setiap tahap tanpa mengunduh ulang sumber."
    )


def closing(d):
    d.chapter(6, "PENUTUP")
    d.sub("6.1 Kesimpulan")
    d.para(
        "Dalam 59 hari pengamatan, MTA mencatat 198.535.658 perjalanan. Total Februari turun 5,16% dari Januari, sementara rata-rata harian naik 5,00%. Perbedaan panjang bulan menjelaskan mengapa pengelola perlu mempertimbangkan kedua ukuran saat menilai perubahan kebutuhan layanan."
    )
    d.para(
        "Kompleks Times Sq-42 St dan Port Authority Bus Terminal mencatat volume tertinggi dengan 7.051.566 perjalanan. Di kelima wilayah, rata-rata perjalanan pada Senin sampai Jumat lebih tinggi daripada akhir pekan. Perbedaan ini mendukung penggunaan kelompok hari yang sepadan dalam analisis cuaca dan layanan."
    )
    d.para(
        "Pada pukul 08.00 hari kerja, rata-rata perjalanan dalam kondisi hujan lebih rendah 10,6% daripada kondisi kering. Pada jam dengan keterlambatan, volume penumpang per kompleks lebih tinggi 5,65% daripada acuannya. Kedua temuan berlaku pada sampel yang memiliki pembanding dan belum membuktikan hubungan sebab akibat."
    )
    d.para(
        "Hasil pengolahan ETL dan ELT sama pada 12 pasangan pengujian. ETL lebih cepat dan membutuhkan ruang basis data lebih kecil. ELT menggunakan memori puncak lebih rendah dan memudahkan penelusuran data dari hasil analisis hingga sumber. Atas pertimbangan tersebut, mart ELT digunakan untuk menyajikan hasil di Superset."
    )
    d.sub("6.2 Saran")
    d.para(
        "Penelitian berikutnya perlu mencakup musim lain dan menggunakan titik cuaca yang lebih dekat dengan setiap kompleks. Frekuensi kedatangan kereta, hari libur, dan gangguan layanan juga perlu diperhitungkan agar perbandingan keterlambatan lebih sepadan. Untuk perencanaan kapasitas, pengujian dapat diulang ketika pemuatan data dan akses dasbor berlangsung bersamaan."
    )


def references(d):
    d.extra("DAFTAR PUSTAKA", "")
    entries = [
        (
            "Metropolitan Transportation Authority",
            "MTA Subway Hourly Ridership, Beginning 2025",
            "https://data.ny.gov/d/5wq4-mkjj",
        ),
        (
            "Copernicus Climate Change Service",
            "ERA5 Data Documentation",
            "https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation",
        ),
        (
            "Open-Meteo",
            "Historical Weather API. ERA5, hourly variables and precipitation",
            "https://open-meteo.com/en/docs/historical-weather-api",
        ),
        (
            "Subway Data NYC",
            "Data Schema. Historical subway trips and stop times",
            "https://subwaydata.nyc/data-schema",
        ),
        (
            "Mobility Database",
            "MTA New York City Transit. GTFS Schedule, feed 516",
            "https://mobilitydatabase.org/feeds/gtfs/mdb-516",
        ),
        ("Metropolitan Transportation Authority", "MTA Subway Stations", "https://data.ny.gov/d/5f5g-n3cz"),
        ("Open-Meteo", "Data Attribution and Licence", "https://open-meteo.com/en/licence"),
        (
            "PostgreSQL Global Development Group",
            "PostgreSQL 16 Documentation",
            "https://www.postgresql.org/docs/16/",
        ),
        (
            "Apache Software Foundation",
            "Apache Arrow Python Documentation",
            "https://arrow.apache.org/docs/python/",
        ),
        ("DuckDB Foundation", "DuckDB Documentation", "https://duckdb.org/docs/"),
        (
            "Apache Software Foundation",
            "Apache Superset Documentation",
            "https://superset.apache.org/docs/intro/",
        ),
        ("Kelompok Smile", "Repositori MTA Subway Big Data. Kode, data uji, dan panduan reproduksi", REPO),
    ]
    for i, entry in enumerate(entries, 1):
        d.reference(i, *entry)


def appendix(d):
    d.extra("LAMPIRAN A\nKAMUS DATA DAN LOG PEMUATAN", "A")
    d.para(
        "Contoh pada Tabel A.1 mengikuti kompleks 611 di Manhattan pada 2 Januari 2026 pukul 08.00. Satu kategori tarif MetroCard mencatat dua perjalanan. Setelah seluruh kategori dijumlahkan, volume pada kompleks dan jam tersebut mencapai 5.607 perjalanan."
    )
    dictionary = rows(BASE / "data_dictionary.csv")
    fields = {
        "fact_ridership_detail": ("station_complex_id", "payment_method", "ridership"),
        "fact_station_hour": ("ridership", "scheduled_matches", "late_arrivals"),
        "station_features": ("ridership_norm", "late_share", "is_outlier"),
    }

    def sample(x):
        value = x["contoh"]
        if x["kolom"] == "ridership":
            return num(value)
        if x["tipe_postgresql"] == "double precision":
            return num(value, 6)
        return value

    d.table(
        "Contoh kolom dan nilai pada tiga tabel",
        [27, 27, 21, 25],
        ["Tingkat", "Kolom", "Tipe", "Contoh nilai"],
        [
            [
                {
                    "fact_ridership_detail": "Detail tarif",
                    "fact_station_hour": "Kompleks per jam",
                    "station_features": "Fitur",
                }[x["tabel"]],
                x["kolom"],
                x["tipe_postgresql"],
                sample(x),
            ]
            for x in dictionary
            if x["kolom"] in fields.get(x["tabel"], ())
        ],
        (3,),
    )
    d.para(
        "Dari 231 kedatangan dengan jadwal yang cocok, sembilan melampaui batas lima menit. Rasio keterlambatan adalah 9 dibagi 231 atau 0,038961. Volume melampaui batas atas IQR, sehingga penanda pencilan bernilai benar."
    )
    logs = rows(EVIDENCE / "loads.csv")
    d.table(
        "Pemuatan mart ELT pada pengulangan pertama skala penuh",
        [33, 18, 13, 17, 19],
        ["Tabel", "Baris", "Kolom", "Detik", "Status"],
        [
            [
                x["target_table"].split(".")[-1],
                num(x["rows_loaded"]),
                x["column_count"],
                num(x["duration_s"], 3),
                x["status"],
            ]
            for x in logs
            if x["target_table"].startswith("tubes_elt_mart.")
        ],
        (1, 2, 3),
    )
    d.para(
        "Kamus 60 kolom tersedia pada ~tubes/data_dictionary.csv~. Log lengkap hasil eksperimen terdapat pada berkas ~loads_all.csv~ di dalam direktori ~tubes/evidence~."
    )

    d.extra("LAMPIRAN B\nKONEKSI DAN REPRODUKSI HASIL", "B")
    d.para(
        "Superset menggunakan konektor PostgreSQL untuk membaca tiga tampilan agregat pada basis data ~mta_tubes~. Hak baca dibatasi sesuai kebutuhan dasbor. Setelah mart diperbarui, tampilan agregat perlu disegarkan."
    )
    d.picture(SHOTS / "dashboard-connection.png", "Koneksi PostgreSQL pada Superset", 142)
    p = d.para("Untuk mengulangi pengujian, gunakan ")
    link(p, "repositori proyek", REPO)
    rich(
        p,
        " dan dua arsip masukan, yaitu ~MTA_ERA5_2026-01_02.zip~ dan ~GTFS_2026-01_02.zip~. Simpan kedua ZIP di folder Downloads. Setelah Docker dan uv siap, jalankan perintah berikut dari direktori utama proyek.",
    )
    cmd = d.doc.add_paragraph()
    cmd.alignment = 1
    rich(cmd, '~bash ci/replay-tubes.sh "$HOME/Downloads"~')
    p = d.para(
        "Skrip memeriksa arsip, menjalankan kedua *notebook*, dan menguji delapan kueri pada PostgreSQL sementara. Nilai indikator dapat dicocokkan dengan "
    )
    link(p, "dasbor Superset", DASHBOARD)
    rich(p, " melalui Cloudflare Access.")
    d.para(
        "Kelompok menggunakan OpenAI Codex untuk membantu penyusunan dan pengujian kode, pemeriksaan hasil, penataan gambar, dan penyuntingan laporan. Angka dalam laporan berasal dari keluaran pengolahan dan catatan pengujian yang disertakan."
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, help="Custom PDF path. The DOCX is written next to it.")
    args = parser.parse_args()
    if args.output and args.output.suffix.lower() != ".pdf":
        parser.error("--output must end in .pdf")
    d = Manuscript()
    introduction(d)
    sources(d)
    # Embed charts from this run, even if an older PNG remains in the gallery.
    with TemporaryDirectory() as tmp:
        plots = Path(tmp)
        render_plots(plots)
        pipelines(d, plots)
        analysis(d, plots)
        dashboard(d)
        benchmark(d, plots)
    closing(d)
    references(d)
    appendix(d)
    if args.output:
        d.publish(args.output)
    else:
        d.publish(ROOT / "output/pdf" / (NAME + ".pdf"), ROOT / "output/docx" / (NAME + ".docx"))


if __name__ == "__main__":
    main()
