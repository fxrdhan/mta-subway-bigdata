"""Render the Indonesian project report from the verified evidence and benchmark CSVs."""

import argparse
import csv
from pathlib import Path
from statistics import mean, stdev
from xml.sax.saxutils import escape

import reportlab
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen.canvas import Canvas
from reportlab.platypus import Paragraph

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "tubes"
EVIDENCE = BASE / "evidence"
GITHUB = "https://github.com/fxrdhan/mta-subway-bigdata"
DASHBOARD = "https://superset.ismilelab-telu.com/superset/dashboard/mta-nyc-ridership/"
NAME = "TUBES_BIGDATA_101032330094_101032300131.pdf"
W, H = A4
L, U = 44, W - 88
NAVY, TEAL, RED = "#12314A", "#007970", "#B2442C"
BODY, MUTED, PALE = "#243E50", "#435E70", "#E7F4F1"
WHITE = "#FFFFFF"
for alias, name in [("Book", "Vera.ttf"), ("Bold", "VeraBd.ttf")]:
    pdfmetrics.registerFont(TTFont(alias, str(Path(reportlab.__file__).parent / "fonts" / name)))


def read_csv(file):
    with file.open() as source:
        return list(csv.DictReader(source))


def num(x, n=0):
    return f"{float(x):,.{n}f}".translate(str.maketrans(".,", ",."))


class Report:
    def __init__(self, path):
        path.parent.mkdir(exist_ok=True, parents=True)
        self.c = Canvas(str(path), pagesize=A4, invariant=1)
        self.c.setTitle("Analisis penumpang, cuaca dan keterlambatan subway New York")
        self.c.setAuthor("Muhammad Abil Khoiri dan Firdaus Arif Ramadhani")
        self.i = 0
        self.y = 0
        self.issues = []

    def box(self, x, y, w, h, color):
        self.c.setFillColor(colors.HexColor(color))
        self.c.rect(x, H - y - h, w, h, stroke=0, fill=1)

    def line(self, x, y, a, b, color=TEAL, weight=1.5):
        self.c.setStrokeColor(colors.HexColor(color))
        self.c.setLineWidth(weight)
        self.c.line(x, H - y, a, H - b)

    def text(self, x, y, value, size=11, color=BODY, bold=False, align="left", limit=None):
        font = "Bold" if bold else "Book"
        self.c.setFont(font, size)
        self.c.setFillColor(colors.HexColor(color))
        width = pdfmetrics.stringWidth(value, font, size)
        if limit and width > limit:
            self.issues.append((self.i, value[:40], round(width - limit)))
        method = {"left": self.c.drawString, "right": self.c.drawRightString, "middle": self.c.drawCentredString}
        method[align](x, H - y, value)

    def end(self):
        if self.i > 1 and self.y > 788:
            self.issues.append((self.i, "overflow", round(self.y - 788)))
        print(self.i, round(self.y), end=" | ")
        self.c.showPage()

    def cover(self):
        self.i = 1
        self.box(0, 0, W, H, NAVY)
        self.box(0, 0, W, 10, "#55D1BB")
        self.text(L, 68, "TUGAS BESAR BIG DATA     /     TK47G06", 11, WHITE, True)
        self.text(L, 103, "Analitik transportasi dan mobilitas perkotaan", 12, "#B6E2DF")
        for i, label in enumerate(["Penumpang, cuaca", "dan keterlambatan", "subway New York"]):
            self.text(L, 188 + 49 * i, label, 38, WHITE, True, limit=U)
        self.text(L, 342, "Perbandingan ETL dan ELT pada data Januari–Februari 2026", 13, WHITE)
        # Original schematic of the three measured inputs converging on one warehouse.
        for i, (name, color) in enumerate([("MTA", "#F7B275"), ("ERA5", "#55D1BB"), ("GTFS-RT", "#8DC9EF")]):
            y = 427 + 50 * i
            self.text(L, y + 4, name, 11, WHITE, True)
            x = 150 + i * 58
            for a, b, c, d in [(125, y, x, y), (x, y, x + 72, 477), (x + 72, 477, 533, 477)]:
                self.line(a, b, c, d, color, 5)
            for cx, cy in [(125, y), (x, y), (x + 72, 477), (533, 477)]:
                self.c.setFillColor(colors.HexColor(WHITE))
                self.c.circle(cx, H - cy, 5, stroke=0, fill=1)
        self.text(L, 637, "KELOMPOK SMILE", 11, "#92DECF", True)
        for i, (name, nim) in enumerate(
            [("Muhammad Abil Khoiri", "101032330094"), ("Firdaus Arif Ramadhani", "101032300131")]
        ):
            self.text(L, 674 + i * 28, name, 14, WHITE)
            self.text(W - L, 674 + i * 28, nim, 13, WHITE, align="right")
        self.line(L, 751, W - L, 751, "#54768A", 1)
        self.text(L, 780, "Semester ganjil 2026/2027", 11, WHITE)
        self.text(W - L, 780, "13 Desember 2026", 11, WHITE, align="right")

    def page(self, section, title):
        self.end()
        self.i += 1
        self.c.bookmarkPage(str(self.i))
        self.c.addOutlineEntry(title, str(self.i))
        self.box(L, 37, 18, 4, TEAL)
        self.text(L + 26, 43, section.upper(), 10, TEAL, True)
        self.text(W - L, 43, "MTA    /    NEW YORK", 9.5, MUTED, True, "right")
        self.text(L, 86, title, 22, NAVY, True, limit=U)
        self.line(L, 799, W - L, 799, "#BDD2D7", 0.7)
        self.text(
            L, 817, "BIG DATA    /    KELOMPOK SMILE                                         JAN–FEB 2026", 8.6, MUTED
        )
        self.text(W - L, 817, f"{self.i:02d}", 10, TEAL, True, "right")
        self.y = 105

    def para(self, body, size=11.2, color=BODY, pad=13):
        paragraph = self.wrap(body, size, color)
        height = paragraph.wrap(U, H)[1]
        paragraph.drawOn(self.c, L, H - self.y - height)
        self.y += height + pad

    def wrap(self, value, size=11.2, color=BODY, bold=False):
        return Paragraph(
            escape(str(value)),
            ParagraphStyle(
                "P",
                fontName="Bold" if bold else "Book",
                fontSize=size,
                leading=size * 1.39,
                textColor=colors.HexColor(color),
            ),
        )

    def sub(self, label):
        self.text(L, self.y + 16, label, 14, NAVY, True, limit=U)
        self.y += 26

    def note(self, label, text):
        p = self.wrap(text, 11)
        height = p.wrap(U - 30, H)[1] + 47
        self.box(L, self.y, U, height, PALE)
        self.box(L, self.y, 3, height, TEAL)
        self.text(L + 15, self.y + 21, label, 11.3, TEAL, True, limit=U - 30)
        p.drawOn(self.c, L + 15, H - self.y - height + 13)
        self.y += height + 15

    def table(self, heads, rows, weights, size=10.5):
        widths = [U * x / sum(weights) for x in weights]
        for i, row in enumerate([heads, *rows]):
            assert len(row) == len(widths)
            items = [self.wrap(value, size if i else min(10, size), BODY if i else WHITE, i == 0) for value in row]
            ht = max(a.wrap(w - 14, H)[1] for a, w in zip(items, widths)) + 13
            self.box(L, self.y, U, ht, NAVY if not i else ("#EEF4F6" if i % 2 else "#F9FBFB"))
            x = L
            for item, w in zip(items, widths):
                item.drawOn(self.c, x + 7, H - self.y - 6 - item.height)
                x += w
            self.y += ht
        self.y += 16

    def pic(self, file, max_h, area=U, x=None):
        image = ImageReader(str(file))
        w, h = image.getSize()
        scale = min(area / w, max_h / h)
        width, height = w * scale, h * scale
        x = L + (U - width) / 2 if x is None else x
        self.box(x - 1, self.y - 1, width + 2, height + 2, "#CADBE1")
        self.c.drawImage(image, x, H - self.y - height, width=width, height=height, mask="auto")
        self.y += height + 12

    def link(self, label, url):
        self.text(L, self.y + 12, label, 11, TEAL, True, limit=U)
        self.c.linkURL(url, (L, H - self.y - 18, W - L, H - self.y + 2), relative=0)
        self.y += 24

    def finish(self):
        self.end()
        self.c.save()
        print("\nReview", self.issues)
        if self.issues:
            raise ValueError("Layout must be corrected")


def opening(r):
    r.cover()
    r.page("Ikhtisar", "Apa yang berubah pada Februari?")
    r.para(
        "Jumlah perjalanan turun 5,16% dari Januari ke Februari. Namun, ketika penyebutnya disamakan menjadi satu hari, volume justru naik 5,00%. Selisih tiga hari kalender cukup untuk mengubah arah kesimpulan.",
        13,
    )
    r.table(
        ["Ukuran", "Januari", "Februari"],
        [
            ["Hari pengamatan", "31", "28"],
            ["Perjalanan", "101.897.556", "96.638.102"],
            ["Rata-rata per hari", "3.287.018", "3.451.361"],
            ["Transfer", "5.426.944", "5.133.125"],
        ],
        [45, 28, 27],
        11,
    )
    r.sub("Dua temuan lain")
    r.para(
        "Pada pukul 08.00 hari kerja, rata-rata perjalanan saat hujan 10,6% lebih rendah daripada saat kering. Angka hujan hanya berasal dari dua jam pengamatan. Estimasi tersebut menggambarkan sampel kecil."
    )
    r.para(
        "Di 248.158 jam-kompleks yang memiliki pembanding, volume pada jam dengan sedikitnya satu estimasi kereta terlambat lebih tinggi 5,65%. Frekuensi kereta yang lebih tinggi dapat menjelaskan sebagian hubungan ini."
    )
    r.note(
        "Cara membaca laporan",
        "Halaman 3–6 membahas pertanyaan, sumber dan arsitektur. Halaman 7–12 menjelaskan transformasi, gudang data dan pengendalian mutu. Halaman 13–20 menyajikan SQL dan dashboard. Halaman 21–26 membandingkan dua pipeline dan menarik kesimpulan.",
    )
    r.para(
        "Semua hasil di atas menggunakan snapshot Januari–Februari 2026. Satu orang yang bepergian beberapa kali bisa dihitung berulang. Istilah penumpang di dashboard merujuk pada volume perjalanan yang tercatat.",
        11,
        MUTED,
    )
    r.page("01   Pendahuluan", "Keputusan yang ingin didukung")
    r.para(
        "Tim perencana layanan membutuhkan ukuran beban stasiun untuk menempatkan petugas dan menilai perubahan dari bulan ke bulan. Total kota dapat menutupi pola lokal, terutama ketika lama bulan, cuaca dan jenis hari berbeda."
    )
    r.para(
        "Kami menggabungkan transaksi masuk MTA dengan cuaca per jam dan estimasi kedatangan kereta. Dua pipeline memakai arsip yang sama agar perbandingan kinerja tidak tercampur dengan perubahan sumber."
    )
    r.table(
        ["Pertanyaan analitik", "Ukuran dan cara menjawab"],
        [
            [
                "Bagaimana volume berubah?",
                "Jumlahkan ridership per bulan, lalu bagi dengan jumlah tanggal yang tercatat.",
            ],
            [
                "Kompleks mana yang paling ramai?",
                "Urutkan jumlah perjalanan setiap kompleks secara global dan di dalam borough.",
            ],
            [
                "Apakah hari kerja lebih ramai?",
                "Bandingkan volume harian rata-rata pada Senin–Jumat dan akhir pekan per wilayah.",
            ],
            [
                "Apa yang tampak ketika hujan?",
                "Bandingkan kondisi hujan dan kering pada jam lokal dan jenis hari yang sama.",
            ],
            [
                "Bagaimana saat ada keterlambatan?",
                "Bandingkan volume dengan acuan di kompleks, jam, jenis hari dan kondisi cuaca yang sama.",
            ],
        ],
        [38, 62],
        11,
    )
    r.sub("KPI ringkasan")
    r.para(
        "Volume = jumlah ridership. Transfer = jumlah transfers dan sudah termasuk dalam volume. Pangsa OMNY = volume OMNY dibagi total terpilih. Perubahan bulanan = 100 × (volume Februari / Januari − 1). Kartu terakhir membutuhkan data kedua bulan."
    )
    r.note(
        "Ruang lingkup",
        "Periode 1 Januari–28 Februari, lima borough New York, 428 kompleks termasuk dua terminal tram. Satu titik cuaca dan satu musim membatasi generalisasi.",
    )
    r.page("02   Dataset", "Tiga sumber, tiga unit observasi")
    r.table(
        ["Sumber", "Unit pengamatan", "Ukuran awal"],
        [
            ["MTA Open Data", "Jam × kompleks × pembayaran × tarif", "3.517.710 baris dan 12 kolom"],
            ["Open-Meteo ERA5", "Satu titik cuaca per jam UTC", "1 respons JSON, 1.440 jam, 6 bidang"],
            [
                "Subway Data NYC",
                "Jurnal perjalanan dan pemberhentian",
                "459.450 perjalanan dan 12.392.022 pemberhentian",
            ],
        ],
        [26, 40, 34],
        11,
    )
    r.sub("Mengapa diperlukan dua referensi?")
    r.para(
        "Jadwal GTFS Static menentukan kapan kereta seharusnya tiba. Versi 5 Desember 2025 mencakup 8 Desember 2025 hingga 16 Mei 2026. Peta kompleks MTA menghubungkan kode peron dengan ID penumpang. Perubahan penamaan historis dapat menyisakan peron yang tidak dikenali."
    )
    r.sub("Profil awal")
    r.para(
        "Kolom MTA mencakup waktu lokal, lokasi, kategori pembayaran dan ukuran numerik. Pemeriksaan menemukan nol kunci tarif berulang dan nol nilai kosong pada MTA serta ERA5. Data GTFS menyediakan kasus alami untuk pengujian kualitas. Tidak ada perjalanan sintetis."
    )
    r.para(
        "Arsip 61 hari mencakup satu hari di setiap sisi rentang penelitian. Hal ini memungkinkan pencocokan perjalanan di sekitar tengah malam. Data tambahan pada batas periode tidak dihitung sebagai volume periode lain."
    )
    r.note(
        "Asal dan pemakaian ulang",
        "Snapshot dasar diambil 11 Desember 2026 UTC. GTFS diverifikasi ulang 13 Desember WIB. Waktu unduh pertama GTFS tidak terekam. Atribusi, ketentuan sumber dan batas lisensi dijelaskan pada halaman 26.",
    )
    r.page("03   Arsitektur", "Dua jalur dari arsip yang sama")
    r.para(
        "ETL memproses berkas di luar PostgreSQL. ELT menyimpan masukan mentah terlebih dahulu agar setiap lapisan dapat ditelusuri dan diproses kembali melalui SQL."
    )
    y = r.y + 4
    for i, (a, b) in enumerate(
        [
            ("MTA + ERA5 + jurnal GTFS-RT", "Jadwal dan peta kompleks"),
            ("Snapshot bersama", "Manifest dan SHA-256"),
            ("ETL   /   Python dan DuckDB", "ELT   /   COPY ke raw"),
            ("Join, fitur dan Parquet", "Staging dan fitur SQL"),
            ("PostgreSQL   /   tubes_etl", "PostgreSQL   /   tubes_elt_mart"),
            ("Mutu dan perbandingan", "View agregat dan Superset"),
        ]
    ):
        for j, name in enumerate([a, b]):
            x = L + j * (U / 2 + 6)
            if i:
                r.line(x + 120, y - 15, x + 120, y, TEAL, 2)
            r.box(x, y, U / 2 - 6, 36, NAVY if i < 2 else ("#E4F3EF" if not j else "#E6EFF7"))
            r.text(x + U / 4 - 3, y + 22, name, 10.5, WHITE if i < 2 else NAVY, True, "middle", U / 2 - 14)
        if i in (0, 1, 4):
            r.line(L + U / 2 - 6, y + 18, L + U / 2 + 6, y + 18, TEAL, 2)
        y += 51
    r.y = y + 6
    r.sub("Batas pengukuran")
    r.para(
        "Enam fungsi utama adalah sumber, ekstraksi, penyimpanan mentah, transformasi, warehouse dan visualisasi. Pemeriksaan kualitas dan log menghubungkan setiap tahap. Pengukuran dimulai pada pembacaan lokal dan berakhir saat transaksi mart selesai."
    )
    r.para(
        "Superset membaca tiga materialized view dari mart ELT. Tabel sumber dapat diaudit ulang dari SQL. Feed streaming Kafka dan Spark tetap terpisah dari arsip historis yang diolah secara batch."
    )
    r.note(
        "Kontrol kesetaraan",
        "Kunci primer dan seluruh nilai fakta dibandingkan per baris. Total yang sama saja belum menjamin bahwa tiap stasiun menerima catatan yang benar.",
    )
    r.page("04   ETL   /   Extract", "Membekukan masukan sebelum join")
    r.para(
        "Dua fungsi di src/tubes_snapshot.py mengunduh data MTA dan ERA5. MTA dibaca per tanggal dan halaman, dengan pengulangan permintaan saat sumber membatasi akses. Respons CSV dikompresi tanpa mengganti nama atau membersihkan isinya. JSON cuaca disimpan utuh."
    )
    r.table(
        ["Catatan sumber", "MTA", "ERA5"],
        [
            ["Fungsi", "extract_etl_source1()", "extract_etl_source2()"],
            ["Format", "CSV gzip", "JSON"],
            ["Ukuran berkas", "80.768.339 byte", "47.668 byte"],
            ["Durasi unduh", "148,920 detik", "0,833 detik"],
            ["Status", "SUCCESS", "SUCCESS"],
        ],
        [30, 35, 35],
        10.5,
    )
    r.sub("Menjaga identitas snapshot")
    r.para(
        "Setiap berkas diperiksa dengan SHA-256, jumlah baris dan inventaris sumber. Dua manifest Git menentukan daftar berkas yang diizinkan. Pemulih menolak isi ZIP yang berbeda, termasuk berkas tambahan di luar inventaris."
    )
    r.para(
        "Jurnal dibaca dari arsip CSV terkompresi. Log terpisah mencatat durasi baca lokal, jumlah kolom, ukuran anggota arsip dan status. Angka itu mengukur akses berkas, sehingga tidak mewakili waktu unduh GTFS dari internet."
    )
    r.note(
        "Bukti yang dapat diperiksa",
        "Lihat tubes/evidence/extract.csv dan kedua berkas manifest di tubes/. Waktu pemrosesan snapshot lokal dilaporkan terpisah dari pengunduhan agar latensi internet tidak masuk benchmark.",
    )


def transform(r):
    r.page("04   ETL   /   Transform", "Memilah estimasi kedatangan kereta")
    r.para(
        "Catatan akhir sebuah perjalanan dapat muncul pada dua arsip di sekitar tengah malam. Menghitung keduanya sebagai kereta terpisah akan menaikkan frekuensi layanan. Karena itu, kami menguji identitas perjalanan dan waktu tiba sebelum menghitung keterlambatan."
    )
    r.table(
        ["Tahap jurnal", "Masuk", "Keluar", "Alasan"],
        [
            ["Kunci perjalanan", "459.450", "459.389", "Satukan UID, waktu awal, arah dan rute yang sama."],
            [
                "Dua waktu tersedia",
                "12.392.022",
                "12.035.326",
                "Abaikan waktu tiba atau waktu penanda akhir yang kosong.",
            ],
            ["Selisih ≤ 120 detik", "12.035.326", "11.348.695", "Hindari prediksi lama yang belum diperbarui."],
            ["Perjalanan × peron", "11.348.695", "11.348.688", "Pilih satu waktu jika konsisten. Sisihkan konflik."],
        ],
        [25, 18, 18, 39],
        10.5,
    )
    r.sub("Mengapa waktu kosong tidak diisi rata-rata?")
    r.para(
        "Membuat waktu tiba buatan bisa mengubah kelas terlambat. Sebanyak 216.200 waktu tiba dan 140.619 penanda akhir kosong, dengan 123 baris beririsan. Total yang dikeluarkan pada tahap kelengkapan waktu adalah 356.696."
    )
    r.para(
        "Sebelum filter, persentase kosong untuk waktu tiba 1,745% dan penanda akhir 1,135%. Setelah filter keduanya nol. Kolom opsional seperti track boleh tetap kosong karena tidak menentukan pencocokan peron."
    )
    r.note(
        "Jejak audit",
        "Profil 76 kolom di tubes/evidence/missing.csv menyimpan ukuran kelompok, tipe saat pembacaan, jumlah kosong dan persentase pada setiap sisi filter. Ketiadaan jadwal dicatat terpisah dari keterlambatan nol.",
    )
    r.page("04   ETL   /   Transform", "Lonjakan yang tetap dihitung")
    r.para(
        "Volume per kompleks dan jam berkisar dari 1 sampai 22.755 perjalanan. Karena beberapa kompleks melayani lebih banyak jalur, satu ambang global berguna untuk menandai pengamatan yang perlu dilihat kembali. Menghapusnya akan menurunkan total pada stasiun tersibuk."
    )
    r.pic(EVIDENCE / "iqr.png", 177)
    r.table(
        ["Ukuran", "Perhitungan", "Hasil"],
        [
            ["Rentang antarkuartil", "Q3 − Q1 = 345 − 35", "310"],
            ["Pagar bawah", "35 − 1,5 × 310", "−430"],
            ["Pagar atas", "345 + 1,5 × 310", "810"],
            ["Di luar pagar", "56.619 / 597.660", "9,47%"],
        ],
        [33, 45, 22],
        11,
    )
    r.para(
        "Kedua diagram memakai sumbu logaritmik agar median 125 dan pengamatan ekstrem terlihat bersama. Setelah pemberian tanda, total tetap 198.535.658 dan rata-rata 332,19 perjalanan per kompleks per jam."
    )
    r.note(
        "Pemakaian indikator",
        "Tanda is_outlier dapat membantu memilih jam untuk ditinjau. Tanda tersebut belum cukup untuk menyimpulkan kesalahan sensor, lonjakan acara atau kepadatan yang tidak aman.",
    )
    r.page("04   ETL   /   Transform", "Dari jam lokal ke fitur analitik")
    r.para(
        "Waktu MTA diubah dari America/New_York menjadi UTC. Untuk 10.00–11.00 New York pada 12 Januari, kunci awalnya 15.00 UTC. Suhu diambil pada awal jam. Akumulasi hujan, presipitasi dan salju memakai catatan 16.00 UTC yang merangkum jam tersebut."
    )
    r.table(
        ["Kelompok fitur", "Aturan", "Nilai analitik"],
        [
            [
                "ridership_norm dan transfers_norm",
                "(x − min) / maks(1, maks − min)",
                "Bandingkan dua ukuran dalam rentang 0–1. Nilai konstan menjadi nol.",
            ],
            ["is_outlier", "Di luar pagar IQR", "Tandai lonjakan tanpa menghapus perjalanan."],
            [
                "is_weekend dan is_commute",
                "Sabtu–Minggu, serta jam mulai 07–09 atau 16–18",
                "Pisahkan ritme mingguan dan jam komuter.",
            ],
            [
                "Tiga indikator cuaca",
                "Hujan, salju saja, atau keduanya nol",
                "One-hot menjaga kategori tanpa memasang urutan semu.",
            ],
            ["transfer_share", "Transfer / volume", "Bandingkan perpindahan pada stasiun berbeda."],
            ["late_share", "Terlambat / cocok", "Ukur porsi keterlambatan untuk jadwal yang bisa dibandingkan."],
            [
                "has_arrival dan has_schedule",
                "Ada observasi dan ada jadwal cocok",
                "Bedakan nol kejadian dari data yang tidak tersedia.",
            ],
        ],
        [26, 35, 39],
        10.4,
    )
    r.note(
        "Penanganan batas",
        "Penyebut nol atau tidak diketahui menghasilkan NULL. Volume asli disimpan di tabel fakta. Seluruh 12 fitur deskriptif dapat dihubungkan kembali ke baris sumber melalui kompleks dan jam.",
    )
    r.page("05   Warehouse", "Dua tingkat rincian dalam satu skema")
    r.para(
        "Kedua jalur memiliki tiga dimensi bersama. Fakta tarif memuat pembayaran dan kategori tarif, sedangkan fakta layanan merangkum seluruh tarif sebelum perjalanan kereta digabungkan."
    )
    y = r.y

    def node(x, dy, w, name, key, dark=False):
        r.box(x, y + dy, w, 51, NAVY if dark else PALE)
        r.text(x + w / 2, y + dy + 19, name, 10.2, WHITE if dark else NAVY, True, "middle", w - 6)
        r.text(x + w / 2, y + dy + 37, key, 9.2, WHITE if dark else BODY, False, "middle", w - 6)

    for start, end in [
        (L + 76, L + 119),
        (L + 253, L + 119),
        (L + 253, L + 386),
        (L + 431, L + 119),
        (L + 431, L + 386),
    ]:
        r.line(start, y + 51, end, y + 115, "#6C9CA8")
    r.line(L + 386, y + 166, L + 386, y + 209)
    node(L, 0, 152, "dim_fare", "12 pasangan tarif")
    node(L + 177, 0, 152, "dim_station", "428 kompleks")
    node(L + 355, 0, 152, "dim_date", "59 tanggal")
    node(L, 115, 238, "fact_ridership_detail", "3.517.710 baris   /   19 kolom", True)
    node(L + 268, 115, 238, "fact_station_hour", "597.660 baris   /   15 kolom", True)
    node(L + 268, 209, 238, "station_features", "597.660 baris   /   14 kolom")
    r.text(L, y + 196, "Dimensi ke fakta        1 : banyak", 10.3, MUTED)
    r.text(L, y + 215, "Fakta jam ke fitur        1 : 1", 10.3, MUTED)
    r.y = y + 279
    r.sub("Kunci dan pemuatan")
    r.para(
        "PK detail menggabungkan transit_hour_utc, station_complex_id, payment_method dan fare_class_category. FK mengarah ke tanggal layanan, kompleks, serta pasangan metode bayar dan jenis tarif. PK fakta jam adalah gabungan dua kolom pertama. Tabel fitur menggunakan pasangan yang sama sebagai PK dan FK."
    )
    r.para(
        "ETL menyalin hasil melalui COPY. Transaksi hanya menerbitkan hasil yang sesuai identitas snapshot. Pemeriksaan kunci mencegah penambahan baris ganda. Skema dan contoh semua 60 kolom tersedia di tubes/data_dictionary.csv."
    )
    r.note(
        "Contoh kompleks 611",
        "Pada 2 Januari pukul 08.00 satu kategori MetroCard berisi 2 perjalanan. Total seluruh tarif mencapai 5.607. Menjumlahkan kedatangan dari setiap kategori akan menghitung satu kereta berulang kali.",
    )
    r.page("05   Validasi", "Enam pemeriksaan pada kedua jalur")
    r.para(
        "Setiap tahap menilai data pada unit yang sesuai. Diagnosis awal memakai jurnal sumber serta sidik volume MTA. Evaluasi akhir memakai fakta dan fitur di PostgreSQL. Perubahan unit dijelaskan agar dua angka tidak ditafsirkan sebagai penghapusan baris yang sama."
    )
    r.table(
        ["Aturan", "Diagnosis awal", "Gerbang akhir pada mart", "ETL / ELT"],
        [
            [
                "Keunikan",
                "61 proyeksi perjalanan berlebih",
                "PK jam × kompleks unik dan PK detail valid",
                "Lulus / lulus",
            ],
            [
                "Kelengkapan",
                "356.696 tanpa satu atau dua waktu",
                "Kunci, volume, transfer dan fitur wajib tersedia",
                "Lulus / lulus",
            ],
            ["Rentang", "686.631 di luar ±120 detik", "Rentang tanggal, jam, volume dan fitur sah", "Lulus / lulus"],
            ["Tipe", "0 waktu awal gagal dikonversi", "60 kolom cocok dengan kontrak tipe", "Lulus / lulus"],
            ["Referensi", "86.219 kode peron di luar peta", "0 baris yatim pada dimensi terkait", "Lulus / lulus"],
            [
                "Distribusi",
                "0 selisih total dan jumlah detail",
                "Total volume dan transfer tetap setelah agregasi",
                "Lulus / lulus",
            ],
        ],
        [20, 28, 35, 17],
        10.2,
    )
    r.sub("Toleransi dan tindakan koreksi")
    r.para(
        "Nilai dihitung dalam satuan utuh. Tidak ada toleransi untuk perubahan total, jumlah detail atau rasio agregat transfer. Dengan 3.517.710 baris, mean detail juga tetap. Pemeriksaan pasangan per kunci menambah perlindungan terhadap pertukaran nilai yang tidak mengubah total."
    )
    r.note(
        "Cakupan",
        "Jumlah masalah awal bisa tumpang tindih. Pemetaan dan filter mengecualikan observasi kereta yang tidak cukup andal. Seluruh volume penumpang dipertahankan. Pelanggaran akhir menggagalkan transaksi.",
    )
    r.page("06   ELT", "Menelusuri hasil sampai berkas asal")
    r.para(
        "ELT mengirim CSV dan respons JSON langsung ke PostgreSQL. Teks awal dipertahankan sehingga pemeriksaan sumber dapat diulang. Metadata sistem mencatat nama berkas dan waktu pemuatan setiap baris raw."
    )
    r.table(
        ["Lapisan", "Peran dan bukti"],
        [
            [
                "Raw",
                "COPY menyimpan 3.517.710 baris MTA dan satu JSON berisi 1.440 jam. Tujuh tabel GTFS mencakup jurnal dan referensi.",
            ],
            [
                "Staging",
                "SQL mengubah tipe, menyesuaikan akumulasi cuaca dan menguji kunci. Kalender layanan juga menangani jadwal setelah pukul 24.00.",
            ],
            [
                "Mart",
                "Fakta detail, fakta per jam dan fitur dibangun dalam PostgreSQL. PERCENTILE_CONT menentukan Q1 dan Q3 untuk IQR.",
            ],
            [
                "Metadata",
                "meta.load_log menyimpan relasi, asal, format, jumlah baris dan kolom, ukuran, skema JSON, durasi serta status.",
            ],
        ],
        [23, 77],
        11,
    )
    r.sub("Mengapa 32.872 jam tidak memiliki rasio?")
    r.para(
        "Sebanyak 6.053 jam-kompleks tidak memiliki kedatangan teramati. Pada 26.819 lainnya terdapat kedatangan namun jadwal tidak bisa dicocokkan. Kedua kelompok tetap menyumbang volume penumpang. Sebaliknya, 29.217 jam layanan tanpa pasangan penumpang tidak masuk LEFT JOIN."
    )
    r.para(
        "Tabel raw menyertakan _source_file dan _loaded_at. Baris log berhasil dicatat dalam transaksi yang sama. Ketika proses gagal, pesan ada pada keluaran proses sementara perubahan transaksi dibatalkan."
    )
    r.note(
        "Pembeda implementasi",
        "ETL menghitung fitur di PyArrow dan menggunakan DuckDB untuk pencocokan jurnal. ELT melakukan pencocokan dan perhitungan setelah data masuk PostgreSQL. Keduanya berbagi aturan jadwal agar definisinya konsisten.",
    )


def analytics(r, folder):
    def query(i):
        return read_csv(next(folder.glob(f"{i:02}_*.csv")))

    r.page("07   SQL   /   01 dan 02", "Apakah semua baris dapat ditelusuri?")
    r.para(
        "Kueri 01 membandingkan COUNT(*) dengan catatan pemuatan enam relasi analitik. Metadata perintah COPY dan INSERT memberi pembanding terpisah dari pembacaan tabel setelah transaksi."
    )
    r.table(
        ["Tabel", "Hasil", "Log", "Selisih"],
        [[x["relation"], num(x["actual_rows"]), num(x["logged_rows"]), x["difference"]] for x in query(1)],
        [40, 23, 23, 14],
        10.5,
    )
    r.sub("02   Pemeriksaan kunci yatim")
    r.para(
        "Tiga LEFT JOIN mempertahankan setiap baris detail. Kolom kunci dimensi yang kosong di hasil join menandakan referensi yang hilang. Penggunaan INNER JOIN untuk pemeriksaan ini justru menyembunyikan baris bermasalah."
    )
    r.table(
        ["Baris detail", "Tanggal hilang", "Kompleks hilang", "Tarif hilang"],
        [[num(v) for v in row.values()] for row in query(2)],
        [26, 24, 27, 23],
        10.5,
    )
    r.note(
        "Interpretasi",
        "Semua jumlah sama dengan log dan ketiga relasi dimensi lengkap. Pemeriksaan ini memastikan bahwa pengelompokan menurut tanggal, kompleks dan tarif tidak kehilangan perjalanan karena kunci yang tidak dikenal.",
    )
    r.para(
        "Skrip tersedia di tubes/sql/analysis/01_counts.sql dan 02_orphans.sql. Hasil untuk semua kueri tersimpan pada folder tubes/evidence/analysis/.",
        11,
        MUTED,
    )
    r.page("07   SQL   /   03 dan 05", "Bulan lebih pendek, hari lebih ramai")
    r.para(
        "Kueri 03 menghitung jumlah perjalanan, transfer dan hari yang benar-benar muncul di fakta detail. Kueri 05 membandingkan tiap bulan dengan bulan sebelumnya menggunakan LAG pada hasil agregasi fakta per jam."
    )
    r.table(
        ["Bulan", "Hari", "Volume", "Transfer", "Rerata harian"],
        [[x["month"], x["days"], num(x["rides"]), num(x["transfers"]), num(x["daily_mean"], 2)] for x in query(3)],
        [18, 12, 24, 20, 26],
        10.5,
    )
    r.table(
        ["Bulan", "Volume sebelumnya", "Δ total", "Δ per hari"],
        [
            [
                x["month"][:7],
                num(x["prior"]) if x["prior"] else "—",
                *[num(x[k], 2) + "%" if x[k] else "—" for k in ["total_change_pct", "daily_change_pct"]],
            ]
            for x in query(5)
        ],
        [20, 34, 24, 22],
        10.5,
    )
    r.sub("Dua cara membaca perubahan bulanan")
    for title, v in [("Total bulan", -5.16), ("Rerata harian", 5.0)]:
        pos = L + 310
        r.text(L, r.y + 17, title, 11, BODY, True)
        r.line(pos, r.y, pos, r.y + 29, NAVY, 0.8)
        r.box(pos + min(0, v * 24), r.y + 4, abs(v * 24), 18, TEAL if v > 0 else RED)
        r.text(
            pos + v * 24 + (6 if v > 0 else -6),
            r.y + 17,
            num(v, 2) + "%",
            10.5,
            NAVY,
            True,
            "left" if v > 0 else "right",
        )
        r.y += 36
    r.y += 12
    r.para(
        "Januari tidak memiliki bulan sebelumnya di dalam snapshot. Nilai pembanding dibiarkan kosong. Mengisinya dengan nol akan memberi kesan bahwa angka pertumbuhan Januari tersedia."
    )
    r.note(
        "Keputusan perencanaan",
        "Gunakan total untuk memperkirakan beban sepanjang bulan. Gunakan rata-rata harian untuk menilai kebutuhan petugas pada satu hari. Keduanya menjawab pertanyaan yang berbeda.",
    )
    r.page("07   SQL   /   04 dan 06", "Kompleks tersibuk di setiap wilayah")
    r.para(
        "Kueri 04 mengurutkan seluruh kompleks menurut jumlah perjalanan. Kueri 06 mengulang peringkat di setiap borough dengan ROW_NUMBER. ID menjadi pemecah seri agar hasil tetap konsisten."
    )
    r.table(
        ["ID", "Kompleks • sepuluh teratas", "Perjalanan"],
        [[x["station_complex_id"], x["station_complex"].split(" (")[0], num(x["rides"])] for x in query(4)],
        [10, 66, 24],
        9.8,
    )
    r.sub("Dua peringkat teratas per borough")
    ranked = query(6)
    r.table(
        ["Wilayah", "Peringkat 1 • ID dan volume", "Peringkat 2 • ID dan volume"],
        [
            [a["borough"], *[v["station_complex_id"] + "    /    " + num(v["rides"]) for v in [a, b]]]
            for a, b in zip(ranked[::2], ranked[1::2])
        ],
        [24, 38, 38],
        9.7,
    )
    r.para(
        "Delapan posisi teratas berasal dari Manhattan. Di Brooklyn, Atlantic Av-Barclays Ctr memimpin dengan 1.702.146 perjalanan walaupun tidak masuk sepuluh besar kota. Peringkat lokal membantu menentukan prioritas tiap wilayah."
    )
    r.page("07   SQL   /   07 dan 08", "Perubahan harian dan jenis hari")
    r.para(
        "Kueri 07 memakai satu baris per tanggal. Jendela berisi hari berjalan dan enam hari sebelumnya. LIMIT diterapkan paling akhir sehingga rata-rata pada awal cuplikan tetap menggunakan riwayat lengkap."
    )
    r.table(
        ["Tanggal", "Volume", "Rerata 7 hari"],
        [[x["service_date"], num(x["rides"]), num(x["moving_7d"], 2)] for x in query(7)],
        [31, 32, 37],
        9.5,
    )
    r.sub("Rerata per hari menurut wilayah")
    cross = query(8)
    r.table(
        ["Wilayah", "42 hari kerja", "17 hari akhir pekan"],
        [
            [a["borough"], num(a["rides_per_day"], 2), num(b["rides_per_day"], 2)]
            for a, b in zip(cross[::2], cross[1::2])
        ],
        [32, 33, 35],
        9.7,
    )
    r.para(
        "Pada 23 Februari, 861.364 perjalanan berada jauh di bawah rerata tujuh hari. Kueri 08 menggabungkan tanggal dan kompleks. Di kelima wilayah, volume harian lebih rendah pada akhir pekan. Hari libur yang jatuh Senin–Jumat tetap berada dalam kelompok hari kerja."
    )


def dashboard(r):
    img = BASE / "superset/evidence"
    r.page("08   Dashboard   /   01", "Ringkasan dan koneksi PostgreSQL")
    r.pic(img / "dashboard-overview.png", 345)
    r.para(
        "Pangsa OMNY mencapai 97,6% dari volume. Manhattan menyumbang 55,6%. Histogram mengukur banyaknya baris detail dalam interval volume. Sebanyak 84,7% baris termasuk dalam kelompok 0–49 penumpang."
    )
    y = r.y
    r.pic(img / "dashboard-connection.png", 173, x=L)
    r.text(L + 148, y + 18, "Koneksi langsung", 13, NAVY, True)
    p = r.wrap(
        "Superset menggunakan konektor PostgreSQL ke database mta_tubes. Peran baca dibatasi pada tiga view agregat. Pengaturan koneksi di kiri sudah disamarkan. Refresh diperlukan jika isi mart berubah. Data ini merupakan snapshot tetap.",
        11,
    )
    height = p.wrap(U - 155, 185)[1]
    p.drawOn(r.c, L + 148, H - y - 31 - height)
    r.link("Buka dashboard melalui Cloudflare Access", DASHBOARD)
    r.page("08   Dashboard   /   02", "Tren dan tiga filter yang saling terkait")
    r.pic(img / "dashboard-monthly.png", 264)
    r.para(
        "Tab bulanan menunjukkan penurunan total. Tab harian menunjukkan sebaran tanggal pembentuk total. Kedua tampilan menggunakan tanggal layanan lokal dari dim_date. Tabel berikut mencocokkan nilai visual dengan SQL ketika filter diterapkan secara bertahap."
    )
    r.table(
        ["Filter kumulatif", "Perjalanan", "Transfer", "Hari"],
        [
            ["Seluruh snapshot", "198.535.658", "10.560.069", "59"],
            ["Februari", "96.638.102", "5.133.125", "28"],
            ["+ Manhattan", "53.591.493", "1.431.366", "28"],
            ["+ OMNY", "52.730.522", "1.424.054", "28"],
        ],
        [39, 25, 23, 13],
        11,
    )
    r.note(
        "Uji silang",
        "Pilih periode 1 Februari sampai sebelum 1 Maret, borough Manhattan, lalu metode OMNY. Histogram harus mencakup 358.472 observasi. Hapus filter sebelum kembali membaca KPI dua bulan.",
    )
    r.page("08   Dashboard   /   03", "Hujan dan volume pada jam yang sama")
    r.pic(img / "dashboard-weather.png", 351)
    r.para(
        "Tiap jam lokal dikelompokkan menurut hari kerja atau akhir pekan. Kondisi hujan berarti rain_mm positif. Kondisi kering mensyaratkan presipitasi dan salju nol. Jam bersalju tanpa hujan tidak dipakai sebagai jam kering."
    )
    r.table(
        ["Pukul 08.00 hari kerja", "Hujan", "Kering"],
        [["Jam pengamatan", "2", "37"], ["Rata-rata perjalanan per jam", "337.669", "377.504"]],
        [52, 23, 25],
        11,
    )
    r.para(
        "Selisih relatif sekitar −10,6%. Pembagi adalah jumlah jam unik, sehingga cuaca yang disalin ke banyak baris tarif tidak terhitung berulang. Dua jam hujan terlalu sedikit untuk menggeneralisasi efeknya ke musim lain."
    )
    r.page("08   Dashboard   /   04", "Keterlambatan dan jam pembanding")
    r.pic(img / "dashboard-service.png", 331)
    r.para(
        "Satu jam ditandai jika sedikitnya satu kedatangan yang cocok terlambat lebih dari lima menit. Rata-rata acuan berasal dari jam tanpa keterlambatan teramati di kompleks, jam lokal, jenis hari dan kondisi cuaca yang sama."
    )
    r.table(
        ["Kondisi filter", "Pasangan", "Terlambat", "Acuan"],
        [["Tanpa filter", "248.158", "394,4", "373,3"], ["Februari, Manhattan, OMNY", "37.591", "711,6", "653,4"]],
        [44, 20, 19, 17],
        10.3,
    )
    r.para(
        "Volume per kompleks per jam lebih tinggi 5,65% pada sampel penuh. Layanan yang lebih sering memberi lebih banyak kesempatan untuk mengamati satu keterlambatan. Periode filter berlaku pada jam terlambat. Acuan tetap memakai dua bulan untuk mempertahankan pembanding."
    )


def performance(r, folder):
    data = read_csv(folder / "runs.csv")
    scales = (25, 50, 75, 100)
    methods = ("ETL", "ELT")

    def group(scale, method):
        result = [x for x in data if x["method"] == method and int(x["scale_pct"]) == scale]
        if sorted(int(x["repeat"]) for x in result) != [1, 2, 3]:
            raise ValueError("Need three complete measurements for every size and method")
        if any(x["violations"] != "0" or x["rules_passed"] != "6" or x["differing_rows"] != "0" for x in result):
            raise ValueError("Benchmark data did not pass the final checks")
        return result

    def values(scale, method, field):
        return [float(x[field]) / (2**20 if field.endswith("_bytes") else 1) for x in group(scale, method)]

    def avg(method, field, scale=100):
        return mean(values(scale, method, field))

    def stat(scale, method, field):
        series = values(scale, method, field)
        return num(mean(series), 2) + " ± " + num(stdev(series), 2)

    r.page("09   Eksperimen", "Perbandingan pada satu mesin")
    r.para(
        "Empat skala menghasilkan dua belas pasangan uji. Setiap pasangan menjalankan ETL dan ELT pada input identik dalam database baru. Posisi pertama bergantian. PostgreSQL dimulai ulang di antara jalur. Cache berkas sistem operasi tidak dikosongkan."
    )
    r.table(
        ["Skala", "Baris detail", "Hari jurnal", "Jam × kompleks", "Aturan akhir"],
        [
            [str(s) + "%", num(row["rows"]), row["journal_days"], num(row["station_hours"]), "6/6 per jalur"]
            for s in scales
            for row in [group(s, "ETL")[0]]
        ],
        [13, 23, 17, 25, 22],
        10.2,
    )
    r.sub("Cara membentuk sampel")
    r.para(
        "Setiap ukuran mengambil awalan CSV MTA, dibulatkan ke bawah. Jadwal, peta dan JSON ERA5 tetap lengkap. Tanggal jurnal menyesuaikan subset dan ditambah sehari di setiap batas. Persentase merujuk ke jumlah baris detail MTA. Komposisi hari dan cuaca dapat berubah antarukuran."
    )
    r.sub("Batas lingkungan pengujian")
    r.para(
        "Klien macOS menjalankan Python 3.13.15, PyArrow 25.0.1 dan DuckDB 1.5.6. PostgreSQL 16.14 berjalan di container Linux dengan alokasi 4 CPU dan 3 GiB RAM. Shared buffers 128 MiB, work_mem 64 MiB dan maintenance_work_mem 256 MiB. Arrow menggunakan empat thread."
    )
    r.note(
        "Integritas pengukuran",
        "Satu percobaan 75% terputus ketika Docker lokal berhenti. Setelah pemulihan, kedua jalur pasangan itu diulang dari awal. Hanya pasangan lengkap yang lolos verifikasi disertakan. Tidak ada hasil yang diisi melalui estimasi.",
    )
    r.page("09   Eksperimen", "Waktu sampai transaksi mart selesai")
    r.table(
        ["Porsi", "Baris MTA", "ETL • detik", "ELT • detik"],
        [
            [str(s) + "%", num(group(s, "ETL")[0]["rows"]), stat(s, "ETL", "total_s"), stat(s, "ELT", "total_s")]
            for s in scales
        ],
        [14, 24, 31, 31],
        10.8,
    )
    r.pic(folder / "benchmark.png", 185)
    etl, elt = [avg(m, "total_s") for m in methods]
    r.para(
        f"Setiap nilai adalah rata-rata ± simpangan baku sampel dari tiga eksekusi. Pada semua data, waktu ELT mencapai {num(elt / etl, 2)} kali waktu ETL. Dari skala 25% ke 100%, waktu ETL meningkat {num(etl / avg('ETL', 'total_s', 25), 2)} kali dan ELT {num(elt / avg('ELT', 'total_s', 25), 2)} kali."
    )
    r.sub("Apa yang diukur?")
    r.para(
        "Timer mencakup pembacaan lokal, pemrosesan tiga sumber, fitur, pembentukan kunci dan validasi dalam transaksi. Unduhan API, pembentukan subset, startup database, pemeriksaan silang setelah commit dan refresh visual Superset berada di luar interval."
    )
    r.para(
        "Grafik menggunakan jumlah baris dalam juta. Garis galat adalah simpangan baku. Perbedaan kecil antarulangan dapat berasal dari cache, proses lokal lain dan penjadwalan I/O.",
        11,
        MUTED,
    )
    r.page("09   Eksperimen", "Tahap termahal dan biaya penyimpanan")
    r.table(
        ["ETL • 100%", "Detik", "ELT • 100%", "Detik"],
        [
            ["Baca MTA", stat(100, "ETL", "extract_s"), "Baca + COPY", stat(100, "ELT", "load_s")],
            ["Transformasi", stat(100, "ETL", "transform_s"), "Staging", stat(100, "ELT", "staging_s")],
            ["Muat dan uji", stat(100, "ETL", "load_s"), "Mart dan uji", stat(100, "ELT", "mart_s")],
        ],
        [24, 26, 23, 27],
        9.9,
    )
    r.para(
        "Durasi baca ETL mencakup CSV penumpang. Pengolahan cuaca dan pembacaan jurnal masuk tahap transformasi. ELT mengalirkan berkas ke COPY sehingga waktu baca dan muat raw diukur bersama. Angka yang dapat dibandingkan langsung adalah total kedua jalur."
    )
    r.table(
        ["Ukuran penuh • MiB", "ETL", "ELT"],
        [
            [label, stat(100, "ETL", field), stat(100, "ELT", field)]
            for label, field in [
                ("Puncak klien", "client_peak_rss_bytes"),
                ("Puncak PostgreSQL", "postgres_peak_bytes"),
                ("Puncak gabungan", "combined_peak_bytes"),
                ("PostgreSQL tersimpan", "postgres_total_bytes"),
                ("Parquet perantara", "intermediate_bytes"),
            ]
        ],
        [38, 31, 31],
        9.95,
    )
    r.para(
        "Puncak gabungan memakai sampel RSS proses Python serta memori anonim dan bersama container pada saat yang sama, sekitar tiap 0,2 detik. Lonjakan yang lebih singkat dapat terlewat. Puncak dua komponen tidak boleh langsung dijumlahkan."
    )
    r.note(
        "Yang tersimpan di ELT",
        f"Raw memakai {num(avg('ELT', 'postgres_raw_bytes'), 2)} MiB, staging {num(avg('ELT', 'postgres_staging_bytes'), 2)} MiB dan mart {num(avg('ELT', 'postgres_mart_bytes'), 2)} MiB. Ukuran mencakup indeks dan TOAST. Log bersama, arsip sumber, WAL dan ruang kerja sementara dikecualikan.",
    )
    r.page("09   Pembahasan", "Kapan memilih ETL atau ELT?")
    r.para(
        f"Pada snapshot penuh, pemuatan menyerap {num(100 * avg('ETL', 'load_s') / etl, 1)}% waktu ETL. Staging menyerap {num(100 * avg('ELT', 'staging_s') / elt, 1)}% waktu ELT. Salah satu operasi besar adalah pencocokan jurnal dengan jadwal peron, kalender dan pengecualian hari layanan."
    )
    r.table(
        ["Aspek", "ETL", "ELT"],
        [
            ["Kecepatan", f"{num(etl, 2)} detik sampai mart selesai.", f"{num(elt, 2)} detik pada data yang sama."],
            [
                "Jejak data",
                "Manifest dan Parquet menjembatani Python dan PostgreSQL.",
                "Raw dan staging dapat ditelusuri dari SQL hingga berkas asal.",
            ],
            [
                "Fleksibilitas",
                "PyArrow mendukung transformasi per batch di luar server.",
                "SQL dapat dihitung ulang dari raw ketika definisi berubah.",
            ],
            [
                "Pemeliharaan",
                "Perlu menyelaraskan skema Arrow, Parquet dan SQL.",
                "Perlu mengatur ruang tiap lapisan, indeks dan refresh view.",
            ],
            [
                "Penyimpanan",
                "Warehouse menyimpan hasil olahan.",
                f"Kapasitas persisten mencapai {num(avg('ELT', 'postgres_total_bytes') / avg('ETL', 'postgres_total_bytes'), 2)} kali ETL.",
            ],
        ],
        [24, 38, 38],
        10.5,
    )
    r.sub("Uji kemudahan perubahan")
    r.para(
        "Satu indikator jam komuter menambah satu ekspresi di tubes_features.py untuk ETL atau elt_features.sql untuk ELT. Kedua jalur juga memerlukan satu baris di features.sql dan satu di expected_types.sql. Jumlahnya seri, tiga baris di tiga berkas per jalur, di luar dokumentasi dan tes."
    )
    r.note(
        "Batas kesimpulan",
        "ETL lebih cepat dalam konfigurasi ini. Tidak ada isolasi pengaruh mesin SQL, algoritma, pengaturan memori atau cache. Satu fitur kecil dan empat skala belum mewakili beban produksi sepanjang tahun.",
    )


def closing(r):
    r.page("10   Kesimpulan", "Gunakan dua ukuran untuk satu kota")
    r.para(
        "Volume dua bulan tetap 198.535.658 perjalanan dan 10.560.069 transfer pada kedua jalur. Pengujian per kunci menemukan nol selisih fakta detail, fakta per kompleks per jam dan fitur turunan. Ketiga dimensi dapat dipakai tanpa kehilangan baris yatim.",
        12,
    )
    r.sub("Implikasi bagi perencana layanan")
    r.para(
        "Kebutuhan harian pada Februari lebih tinggi meski total bulannya lebih rendah. Petugas dapat memakai peringkat per wilayah untuk memilih lokasi pemantauan. Kondisi hujan dan jam dengan estimasi keterlambatan sebaiknya ditinjau bersama frekuensi layanan dan kalender kejadian."
    )
    r.sub("Rekomendasi bagi tim data")
    r.para(
        "Pilih ETL ketika waktu penyelesaian dan kapasitas database menjadi prioritas pada mesin yang diuji. Pertahankan ELT sebagai sumber Superset ketika penelusuran dari SQL dan penghitungan ulang dari raw lebih penting. Hasil identik memungkinkan keputusan ini didasarkan pada biaya dan pola kerja."
    )
    r.sub("Perbaikan yang paling bernilai")
    r.para(
        "Perpanjang periode ke musim lain, gunakan cuaca dari beberapa lokasi dan tambahkan kalender gangguan. Cocokkan juga jumlah kereta per jam ketika membandingkan keterlambatan. Ulangi pengukuran pada beban bersamaan sebelum menetapkan kapasitas server."
    )
    r.note(
        "Batas analisis",
        "Arsip historis memberikan estimasi, bukan pencatatan sensor kedatangan yang sempurna. Pengamatan yang hilang dan perubahan peta kompleks dapat memengaruhi cakupan. Hubungan cuaca dan volume tidak menetapkan sebab akibat.",
    )
    r.page("11   Sumber dan metode", "Rujukan dan jejak pengerjaan")
    r.para(
        "Tautan di halaman ini mengarah ke sumber data, dokumentasi pustaka dan artefak proyek. Identitas berkas dan ukuran setiap sumber disimpan pada manifest repository."
    )
    for label, url in [
        ("01    MTA • Subway Hourly Ridership, mulai 2025", "https://data.ny.gov/d/5wq4-mkjj"),
        ("02    MTA • pemetaan kompleks dan kode peron", "https://data.ny.gov/d/5f5g-n3cz"),
        (
            "03    Copernicus Climate Change Service • ERA5",
            "https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation",
        ),
        ("04    Open-Meteo • Historical Weather API", "https://open-meteo.com/en/docs/historical-weather-api"),
        ("05    Subway Data NYC • jurnal perjalanan historis", "https://subwaydata.nyc/data-schema"),
        ("06    Mobility Database • GTFS Static MTA, feed 516", "https://mobilitydatabase.org/feeds/gtfs/mdb-516"),
        ("07    Repository dan panduan reproduksi", GITHUB),
        ("08    Dashboard Apache Superset", DASHBOARD),
    ]:
        r.link(label, url)
    r.sub("Lisensi dan atribusi")
    r.para(
        "ERA5 diperoleh melalui Open-Meteo dengan atribusi CC BY 4.0. Untuk MTA, metadata snapshot tidak memuat pernyataan lisensi eksplisit. Ikuti ketentuan NY Open Data dan masing-masing penyedia jurnal serta jadwal sebelum mendistribusikan ulang data di luar kelas."
    )
    r.sub("Pustaka dan alat")
    r.para(
        "Python, Requests, PyArrow, DuckDB, PostgreSQL, Docker, Jupyter, psutil, Matplotlib, Apache Superset dan ReportLab. Versi utama dan tautan dokumentasi terdapat dalam panduan proyek dan berkas dependensi."
    )
    r.note(
        "Penggunaan AI generatif",
        "OpenAI Codex digunakan untuk membantu penyusunan dan pengujian kode Python dan SQL, pemeriksaan hasil, pengaturan visual, dokumentasi dan penyusunan naskah. Dasar angka adalah keluaran pipeline dan log pengukuran yang dilampirkan.",
    )


def appendix(r):
    r.page("Lampiran A", "Kamus data dan bukti pendukung")
    r.para(
        "Satu contoh mengikuti kompleks 611, tanggal 2 Januari 2026, pukul 08.00 waktu New York. Pilihan kolom di bawah menjelaskan pemindahan unit dari satu tarif ke seluruh pembayaran di kompleks yang sama."
    )
    dictionary = read_csv(BASE / "data_dictionary.csv")
    fields = {
        "fact_ridership_detail": ["transit_hour_utc", "station_complex_id", "payment_method", "ridership"],
        "fact_station_hour": ["ridership", "scheduled_matches", "late_arrivals"],
        "station_features": ["ridership_norm", "late_share", "is_outlier"],
    }
    for relation, columns in fields.items():
        r.sub(relation)
        r.table(
            ["Kolom", "Tipe", "Contoh", "Sumber"],
            [
                [x["kolom"], x["tipe_postgresql"], x["contoh"], x["sumber"]]
                for x in dictionary
                if x["tabel"] == relation and x["kolom"] in columns
            ],
            [33, 21, 27, 19],
            9.8,
        )
    r.para(
        "Kamus lengkap tersedia di tubes/data_dictionary.csv. Angka 9 dari 231 memberi rasio terlambat 0,038961. Nilai 5.607 melebihi pagar IQR untuk kompleks per jam, sehingga penanda bernilai benar."
    )
    r.page("Lampiran B", "Log pemuatan dan reproduksi")
    logs = read_csv(EVIDENCE / "loads.csv")
    r.para(
        "Cuplikan berikut berasal dari pengulangan pertama skala 100%. Durasi per tabel mengikuti jam PostgreSQL. Berkas CSV lengkap memuat metadata kolom, waktu mulai dan selesai, serta ukuran dan status pemuatan."
    )
    cases = [row for row in logs if row["target_table"].startswith("tubes_elt_mart.")]
    r.table(
        ["Tabel mart ELT", "Baris", "Kolom", "Detik", "Status"],
        [
            [
                x["target_table"].split(".")[-1],
                num(x["rows_loaded"]),
                x["column_count"],
                num(x["duration_s"], 3),
                x["status"],
            ]
            for x in cases
        ],
        [35, 19, 14, 14, 18],
        9.7,
    )
    r.sub("Peta berkas pendukung")
    r.table(
        ["Lokasi dalam repository", "Isi"],
        [
            ["tubes/evidence/", "extract.csv, missing.csv, profile.csv, loads.csv, quality.csv dan iqr.json"],
            ["tubes/sql/analysis/", "Delapan kueri. Hasil dan interpretasi ada di tubes/evidence/analysis/."],
            ["tubes/benchmark/", "runs.csv berisi 24 pengukuran. summary.csv menyajikan rerata dan simpangan baku."],
            ["tubes/superset/", "Ekspor proyek, SQL sumber dan bukti visual empat tab serta filter."],
            [
                "ci/replay-tubes.sh",
                "Uji baru dari dua ZIP terpisah, memakai PostgreSQL sementara tanpa membuka port.",
            ],
        ],
        [43, 57],
        10.5,
    )
    r.para(
        "Lampiran data terpisah menggunakan MTA_ERA5_2026-01_02.zip dan GTFS_2026-01_02.zip. Kedua arsip diperiksa dengan manifest sebelum pemuatan.",
        11,
        MUTED,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "output/pdf" / NAME)
    args = parser.parse_args()
    r = Report(args.output)
    opening(r)
    transform(r)
    analytics(r, EVIDENCE / "analysis")
    dashboard(r)
    performance(r, BASE / "benchmark")
    closing(r)
    appendix(r)
    r.finish()


if __name__ == "__main__":
    main()
