// Builds Dokumentasi_ELT (Tugas Minggu 11: implementasi ELT pipeline) in the same formal format as the Week 9 and 10 reports.
// Usage: node build11.js <repo> <results11.json> <shots dir> <out.docx> [toc_pages.json]
// Figures come from the executed notebook (results11.json is extracted from it) and from screenshots in <shots dir>.
const fs = require("fs");
const path = require("path");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, ImageRun, ExternalHyperlink,
  AlignmentType, HeadingLevel, WidthType, BorderStyle, ShadingType, LevelFormat, Footer, PageNumber,
  NumberFormat, TabStopType, LeaderType, Tab, SectionType, VerticalAlign, Bookmark, InternalHyperlink,
  PageOrientation, VerticalAlignSection,
} = require("docx");

const REPO = process.argv[2];
const R = JSON.parse(fs.readFileSync(process.argv[3], "utf8"));
const SHOTS = process.argv[4];
const OUT = process.argv[5];
const TOC_PAGES = process.argv[6] && fs.existsSync(process.argv[6]) ? JSON.parse(fs.readFileSync(process.argv[6], "utf8")) : {};
const DIAGRAM = path.join(REPO, "tugas_minggu11/diagram/implementasi_elt.png");
const LOGO = path.join(__dirname, "assets/logo_telkom.png");
const FONT = "Times New Roman";
const MONO = "Courier New";
const GRAY = "8C8C8C";

const CM = 567;
const PAGE = { width: 11906, height: 16838 };
const MARGIN = { top: 3 * CM, right: 3 * CM, bottom: 3 * CM, left: 4 * CM, header: 708, footer: 708 };
const CONTENT_W = PAGE.width - MARGIN.left - MARGIN.right;
const LINE = 360;

// Indonesian number formatting: 47.760.351 and 1,5.
const n = (x, d = 0) => Number(x).toLocaleString("id-ID", { minimumFractionDigits: d, maximumFractionDigits: d });
const idn = (v) => String(v).replace(/\d{1,3}(?:,\d{3})+/g, (m) => m.replace(/,/g, "."));
const idnRows = (rows) => rows.map((r) => r.map(idn));
const B = R.batch;
const S = R.stream;
// "688.0" -> 688, "48456947" -> 48.456.947, "402.9" -> 402,9
const num = (v) => /^\d+(\.0+)?$/.test(String(v)) ? n(Math.round(Number(v))) : (/^\d+\.\d+$/.test(String(v)) ? n(Number(v), 1) : idn(v));
const MONTHS = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli", "Agustus", "September", "Oktober", "November", "Desember"];
const dateId = (iso) => { const [y, m, d] = iso.split("-").map(Number); return `${d} ${MONTHS[m - 1]} ${y}`; };

function fit(widths) {
  const total = widths.reduce((a, b) => a + b, 0);
  const out = widths.map((w) => Math.round((w * CONTENT_W) / total));
  out[out.length - 1] += CONTENT_W - out.reduce((a, b) => a + b, 0);
  return out;
}

function runs(text, base = {}) {
  return String(text).split(/(\*\*[^*]+\*\*|\*[^*]+\*|`[^`]+`)/).filter(Boolean).map((part) => {
    if (part.startsWith("**")) return new TextRun({ ...base, text: part.slice(2, -2), bold: true });
    if (part.startsWith("`")) {
      const size = base.size ? base.size - 2 : 22;
      return new TextRun({ ...base, text: part.slice(1, -1), font: MONO, size });
    }
    if (part.startsWith("*") && part.length > 2) return new TextRun({ ...base, text: part.slice(1, -1), italics: true });
    return new TextRun({ ...base, text: part });
  });
}
const plain = (text) => String(text).replace(/[*`]/g, "");

const body = (text) => new Paragraph({
  children: runs(text), alignment: AlignmentType.JUSTIFIED,
  indent: { firstLine: 720 }, spacing: { after: 120, line: LINE },
});
let numberedList = 0;
const numbered = (items) => {
  numberedList += 1;
  return items.map((text) => new Paragraph({
    numbering: { reference: "numbers", level: 0, instance: numberedList }, children: runs(text),
    alignment: AlignmentType.JUSTIFIED, spacing: { after: 60, line: LINE },
  }));
};

const toc = [];
let chapter = 0;
let tableNo = 0;
let figureNo = 0;
function anchor(entry) {
  entry.anchor = `_Toc${String(toc.length + 1).padStart(3, "0")}`;
  toc.push(entry);
  return entry.anchor;
}
function bab(roman, title, { first = false } = {}) {
  chapter += 1; tableNo = 0; figureNo = 0;
  const id = anchor({ level: 0, text: `BAB ${roman} ${title}`, search: title });
  return new Paragraph({
    heading: HeadingLevel.HEADING_1, alignment: AlignmentType.CENTER, pageBreakBefore: !first,
    children: [new Bookmark({ id, children: [new TextRun({ text: `BAB ${roman}` }), new TextRun({ text: title, break: 1 })] })],
  });
}
function sub(num, title) {
  const text = `${num} ${title}`;
  const id = anchor({ level: 1, text, search: plain(text) });
  return new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new Bookmark({ id, children: runs(text) })] });
}
function sub3(num, title) {
  const text = `${num} ${title}`;
  const id = anchor({ level: 2, text, search: plain(text) });
  return new Paragraph({ heading: HeadingLevel.HEADING_3, children: [new Bookmark({ id, children: runs(text) })] });
}
function unnumbered(title) {
  const id = anchor({ level: 0, text: title, search: title });
  return new Paragraph({ heading: HeadingLevel.HEADING_1, alignment: AlignmentType.CENTER, pageBreakBefore: true,
    children: [new Bookmark({ id, children: [new TextRun({ text: title })] })] });
}

const line = { style: BorderStyle.SINGLE, size: 4, color: GRAY };
const cellBorders = { top: line, bottom: line, left: line, right: line };
const none = { style: BorderStyle.NONE, size: 0, color: "FFFFFF" };
const noBorders = { top: none, bottom: none, left: none, right: none };

function cell(text, width, { header = false, keepNext = false, align } = {}) {
  return new TableCell({
    width: { size: width, type: WidthType.DXA }, borders: cellBorders,
    shading: header ? { type: ShadingType.CLEAR, color: "auto", fill: "E7E6E6" } : undefined,
    margins: { top: 50, bottom: 50, left: 90, right: 90 },
    children: [new Paragraph({
      alignment: header ? AlignmentType.CENTER : (align || AlignmentType.LEFT),
      spacing: { line: 240 }, keepNext,
      children: runs(text, { size: 19, bold: header || undefined }),
    })],
  });
}

function caption(kind, no, text, size) {
  return [new TextRun({ text: `${kind} ${chapter}.${no} `, bold: true, size }), ...runs(text, { size })];
}

const tableChecks = [];
// numeric: indexes of right-aligned columns
function table(title, rawWidths, header, rows, { numeric = [] } = {}) {
  tableNo += 1;
  const widths = fit(rawWidths);
  const trs = [new TableRow({ tableHeader: true, cantSplit: true,
    children: header.map((h, i) => cell(h, widths[i], { header: true, keepNext: true })) })];
  rows.forEach((row, r) => {
    const keepNext = r < rows.length - 1;
    trs.push(new TableRow({ cantSplit: true, children: row.map((c, i) => cell(c, widths[i],
      { keepNext, align: numeric.includes(i) ? AlignmentType.RIGHT : undefined })) }));
  });
  tableChecks.push({ caption: plain(`Tabel ${chapter}.${tableNo} ${title}`), last: rows[rows.length - 1].map(plain) });
  return [
    new Paragraph({ alignment: AlignmentType.CENTER, keepNext: true, spacing: { before: 200, after: 80 },
      children: caption("Tabel", tableNo, title, 22) }),
    new Table({ width: { size: CONTENT_W, type: WidthType.DXA }, columnWidths: widths, rows: trs }),
    new Paragraph({ spacing: { after: 120 }, children: [] }),
  ];
}
const tref = (k = 1) => `Tabel ${chapter}.${tableNo + k}`;
const fref = (k = 1) => `Gambar ${chapter}.${figureNo + k}`;

function pngSize(file) {
  const b = fs.readFileSync(file);
  return { w: b.readUInt32BE(16), h: b.readUInt32BE(20) };
}

// Images are scaled to the text width, and further down if they would be taller than maxHeightIn.
function figure(full, title, alt, { widthIn = 5.9, maxHeightIn = 8.2, before = 160 } = {}) {
  figureNo += 1;
  const { w, h } = pngSize(full);
  const wIn = Math.min(widthIn, (maxHeightIn * w) / h);
  const width = Math.round(wIn * 96);
  const height = Math.round((width * h) / w);
  return [
    new Paragraph({
      alignment: AlignmentType.CENTER, keepNext: true, spacing: { before, after: 60 },
      children: [new ImageRun({ type: "png", data: fs.readFileSync(full), transformation: { width, height },
        altText: { title: `Gambar ${chapter}.${figureNo}`, description: alt, name: path.basename(full) } })],
    }),
    new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 200 },
      children: caption("Gambar", figureNo, title, 22) }),
  ];
}
const shot = (file, title, alt, opts) => figure(path.join(SHOTS, file), title, alt, opts);
const landscapeFigure = (full, title, alt) => ({ landscape: figure(full, title, alt, { widthIn: 9.0, maxHeightIn: 5.6, before: 0 }) });


// ---------- Cover ----------
const center = (text, { size = 24, bold = false, after = 0, before = 0 } = {}) => new Paragraph({
  alignment: AlignmentType.CENTER, spacing: { before, after, line: 276 }, children: runs(text, { size, bold }),
});
function coverMembers() {
  const widths = [3800, 2000];
  const row = (name, nim) => new TableRow({ children: [name, nim].map((t, i) => new TableCell({
    width: { size: widths[i], type: WidthType.DXA }, borders: noBorders, verticalAlign: VerticalAlign.CENTER,
    margins: { top: 20, bottom: 20, left: 80, right: 80 },
    children: [new Paragraph({ alignment: i === 0 ? AlignmentType.LEFT : AlignmentType.RIGHT, children: runs(t) })],
  })) });
  return new Table({ alignment: AlignmentType.CENTER, width: { size: widths[0] + widths[1], type: WidthType.DXA },
    columnWidths: widths, borders: noBorders,
    rows: [row("Muhammad Abil Khoiri", "101032330094"), row("Firdaus Arif Ramadhani", "101032300131")] });
}
const logo = pngSize(LOGO);
const LOGO_W = Math.round(5 / 2.54 * 96);
const cover = [
  center("DOKUMENTASI IMPLEMENTASI", { size: 28, bold: true, after: 60 }),
  center("MATA KULIAH BIG DATA", { size: 24, bold: true, after: 400 }),
  center("IMPLEMENTASI *ELT PIPELINE*", { size: 32, bold: true, after: 60 }),
  center("UNTUK DATA PENUMPANG DAN KETERLAMBATAN", { size: 32, bold: true, after: 60 }),
  center("MTA SUBWAY", { size: 32, bold: true, after: 200 }),
  center("Tugas Minggu 11: Implementasi *ELT Pipeline*", { size: 24, after: 560 }),
  new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 560 }, children: [new ImageRun({
    type: "png", data: fs.readFileSync(LOGO),
    transformation: { width: LOGO_W, height: Math.round((LOGO_W * logo.h) / logo.w) },
    altText: { title: "Logo Universitas Telkom", description: "Logo vertikal Universitas Telkom", name: "logo_telkom.png" } })] }),
  center("Disusun oleh:", { after: 60 }),
  center("Kelompok Smile (Kelas TK47G06)", { bold: true, after: 120 }),
  coverMembers(),
  center("Dosen pengampu:", { before: 360, after: 60 }),
  center("Angel Metanosa Afinda, S.Kom., M.Kom. (MFC)", { after: 1000 }),
  center("PROGRAM STUDI S1 TEKNIK KOMPUTER", { size: 26, bold: true }),
  center("FAKULTAS TEKNIK ELEKTRO", { size: 26, bold: true }),
  center("UNIVERSITAS TELKOM", { size: 26, bold: true }),
  center("2026", { size: 26, bold: true }),
];

// ---------- Derived text ----------
const LC = B.load_check;
const SEC = B.stage_seconds;
const second = B.second;
const third = B.third;
const secondText = `*Run* kedua memakai \`run_elt(force_days=1)\` sehingga hari terakhir (${B.refreshed_day_id}) diekstraksi ulang walaupun tidak berubah. Dengan begitu, seluruh tahap benar-benar dijalankan oleh fungsi terintegrasi: ${n(second.hari)} hari (${n(second.baris_extract)} baris) diekstraksi, dimuat sebagai ${n(second.berkas_load)} berkas bronze baru, lalu bulan ${second.bulan.join(", ")} ditransformasi ulang, divalidasi, dan disalin ke PostgreSQL.`;
const thirdText = third.bulan.length
  ? `*Run* ketiga memakai \`run_elt()\` biasa dan hanya memproses ${n(third.hari)} hari yang direvisi MTA, pada bulan ${third.bulan.join(", ")}.`
  : "*Run* ketiga memakai `run_elt()` biasa; karena *fingerprint* seluruh hari tidak berubah, *run* ini tidak mengekstraksi maupun memuat data baru dan selesai tanpa mengubah bronze, silver, gold, ataupun PostgreSQL.";
const EV = B.etl_vs_elt;
const etlText = EV.common
  ? `Untuk ${n(EV.common)} hari yang ada di kedua skema, total \`ridership\` harian sama persis pada ${n(EV.same)} hari${EV.different ? `; ${n(EV.different)} hari berbeda dan ${n(EV.revised)} di antaranya memiliki waktu revisi server yang berbeda, artinya MTA merevisi hari tersebut setelah *run* ETL Minggu 10` : ""}.`
  : "Skema `etl` Minggu 10 tidak memiliki hari yang sama untuk dibandingkan.";
const bronzeFirst = S.bronze_by_date.length ? dateId(S.bronze_by_date[0][0]) : "";
const passed = (rows) => rows.filter((r) => r[4] === "Berhasil").length;
const allTests = B.tests.length + S.tests.length;
const allPassed = passed(B.tests) + passed(S.tests);

// ---------- Content ----------
const content = [
  bab("I", "PENDAHULUAN", { first: true }),
  sub("1.1", "Studi Kasus dan Tujuan Pengolahan Data"),
  body("Proyek Kelompok Smile menganalisis dan memprediksi volume penumpang kereta bawah tanah New York berdasarkan *dataset* MTA Subway Hourly Ridership, dilengkapi data *real-time* GTFS tentang posisi dan prediksi kedatangan kereta. Pada Minggu 9 telah disusun rancangan arsitektur ETL dan ELT, dan pada Minggu 10 pendekatan ETL telah diimplementasikan. Dokumentasi ini memaparkan implementasi pendekatan ELT (*Extract, Load, Transform*) dengan dataset, studi kasus, dan *target storage* yang sama, berjalan di klaster Kubernetes laboratorium."),
  body("Tujuan pengolahan data tidak berubah, yaitu menyediakan data bersih dan agregat yang siap dianalisis untuk pola penumpang dan keterlambatan kereta. Perbedaannya terletak pada urutan proses. Data mentah lebih dahulu dimuat ke *data lake* MinIO tanpa diubah dan tetap disimpan sebagai lapisan bronze. Setelah itu, transformasi dijalankan langsung di atas data yang sudah tersimpan untuk menghasilkan lapisan silver (baris bersih) dan gold (agregat), dan salinan gold disimpan di PostgreSQL. Data mentah dan hasil transformasi berada di lokasi yang terpisah sehingga data mentah dapat diproses ulang kapan pun."),
  sub("1.2", "Sumber dan Karakteristik Dataset"),
  body(`Implementasi memproses tiga sumber data yang tercantum pada ${tref()}. Sumber utama adalah *dataset* MTA Subway Hourly Ridership yang diekstraksi seluruh riwayatnya, yaitu ${n(B.days)} hari dari ${B.first_day_id} sampai ${B.last_day_id} dengan ${n(B.rows)} baris. Atribut *dataset* tersebut tercantum pada ${tref(2)}.`),
  ...table("Sumber Data yang Diproses", [2100, 2500, 2400, 2026], ["Dataset", "Lokasi dan format", "Volume", "Pembaruan"], [
    ["MTA Subway Hourly Ridership: Beginning 2025", "data.ny.gov (SODA API), CSV", `${n(B.rows)} baris, ${n(B.days)} hari, 12 atribut`, "Mingguan; setiap pembaruan juga merevisi beberapa bulan terakhir"],
    ["MTA GTFS-Realtime Subway (8 *feed*)", "api-endpoint.mta.info, Protocol Buffers", `±16 pesan per menit, ±${n(S.mb_per_hour, 1)} MB protobuf per jam`, "Sekitar 30 detik"],
    ["GTFS statis Subway", "rrgtfsfeeds (Amazon S3), ZIP berisi CSV", `${n(S.static_trips)} perjalanan dan ${n(S.static_stop_times)} jadwal berhenti (${n(S.static_mb, 1)} MB)`, "Berkala; dimuat ke bronze setiap hari"],
  ]),
  ...table("Atribut Dataset MTA Subway Hourly Ridership", [2300, 1500, 5226], ["Atribut", "Tipe di bronze", "Keterangan"], [
    ["`transit_timestamp`", "TIMESTAMP", "Awal jam pencatatan (waktu lokal New York)"],
    ["`transit_mode`", "VARCHAR", "Moda: *subway*, *staten_island_railway*, atau *tram*"],
    ["`station_complex_id`", "VARCHAR", "Kode kompleks stasiun"],
    ["`station_complex`", "VARCHAR", "Nama kompleks stasiun beserta jalurnya"],
    ["`borough`", "VARCHAR", "Wilayah: Bronx, Brooklyn, Manhattan, Queens, Staten Island"],
    ["`payment_method`", "VARCHAR", "Metode pembayaran: `omny` atau `metrocard`"],
    ["`fare_class_category`", "VARCHAR", "Kategori tarif, misalnya *OMNY - Full Fare*"],
    ["`ridership`", "DOUBLE", "Jumlah penumpang yang masuk dalam jam tersebut"],
    ["`transfers`", "DOUBLE", "Jumlah penumpang transfer dalam jam tersebut"],
    ["`latitude`, `longitude`", "DOUBLE", "Koordinat kompleks stasiun"],
    ["`georeference`", "VARCHAR", "Koordinat dalam format teks `POINT (lon lat)`"],
  ]),
  sub("1.3", "Target Storage"),
  body(`*Target storage* mengikuti rancangan Minggu 9, yaitu MinIO sebagai *data lake* dan PostgreSQL 16 sebagai *warehouse*. Seluruh objek tugas ini disimpan di bawah prefix \`s3://mta/elt/\` pada MinIO, sedangkan tabelnya berada di skema \`elt\` pada basis data \`mta\`, terpisah dari skema \`etl\` Minggu 10. Pembagian lapisannya tercantum pada ${tref()}. Apache Kafka hanya berperan sebagai penyangga pesan GTFS-Realtime, bukan sebagai *target storage*.`),
  ...table("Lapisan Penyimpanan pada Target Storage", [2300, 3700, 3026], ["Lapisan", "Lokasi", "Isi"], [
    ["Bronze (data mentah)", "MinIO `elt/bronze/ridership/`, `elt/bronze/gtfs-rt/`, `elt/bronze/gtfs-static/`", "Data dari sumber apa adanya: Parquet harian ridership, pesan GTFS-RT, dan ZIP jadwal statis"],
    ["Katalog data mentah", "PostgreSQL `elt.raw_ridership_file`, `elt.gtfs_static_file`, `elt.gtfs_raw_load_batch`", "Daftar berkas mentah, *fingerprint* server, ukuran, MD5, dan log Load"],
    ["Silver (baris bersih)", "MinIO `elt/silver/ridership/`, `elt/silver/gtfs-rt/`", "Baris hasil pembersihan beserta fitur turunan"],
    ["Gold (agregat)", "MinIO `elt/gold/` dan PostgreSQL `elt.fact_*`, `elt.dim_*`, `elt.gtfs_delay_*`", "Agregat dan dimensi siap pakai"],
  ]),
  sub("1.4", "Lingkungan dan Tools Implementasi"),
  body(`Seluruh komponen berjalan di *namespace* \`mta-pipeline\` pada klaster Kubernetes laboratorium; MinIO dan PostgreSQL memakai layanan bersama yang sudah tersedia di klaster. Jalur *batch* ditulis dalam satu *notebook* Jupyter (\`ELT_Pipeline.ipynb\`) yang dieksekusi di klaster dengan \`jupyter nbconvert --execute\` sebagai Job Kubernetes, sehingga dekat dengan MinIO dan PostgreSQL. Jalur *streaming* berjalan terus-menerus sebagai layanan. *Tools* yang dipakai tercantum pada ${tref()}, sedangkan alokasi sumber dayanya tercantum pada ${tref(2)}.`),
  ...table("Tools dan Library yang Dipakai", [2900, 1500, 4626], ["Tools atau library", "Versi", "Peran"], [
    ["Python", "3.13 dan 3.10", "Bahasa pemrograman *notebook* dan *producer* (3.13) serta aplikasi Spark (3.10, bawaan *image*)"],
    ["requests", "2.x", "Mengakses SODA API, *feed* GTFS-RT, dan GTFS statis"],
    ["PyArrow", "25.0.1", "Membaca CSV dengan skema tetap dan menulis Parquet hasil Extract"],
    ["boto3", "1.x", "Mengunggah, mendaftar, dan memeriksa objek MinIO (ETag/MD5)"],
    ["DuckDB (ekstensi httpfs)", "1.5.6", "Mesin transformasi *batch* yang membaca dan menulis Parquet langsung di MinIO"],
    ["pandas", "3.1.1", "Menampilkan hasil pemeriksaan dan pengujian di *notebook*"],
    ["psycopg", "3.x", "Koneksi ke PostgreSQL, perintah COPY, dan transaksi"],
    ["Jupyter nbconvert", "7.x", "Mengeksekusi *notebook* di klaster sebagai Job"],
    ["Apache Kafka (mode KRaft)", "4.3.1", "Penyangga pesan GTFS-RT, topik `mta-gtfs-stream`"],
    ["confluent-kafka", "2.16.1", "Klien Kafka pada *producer* dan *notebook*"],
    ["Apache Spark Structured Streaming", "4.2.1", "Query Load (Kafka → bronze) dan Transform (bronze → silver dan gold)"],
    ["hadoop-aws (S3A) dan AWS SDK v2", "3.5.0 dan 2.35.4", "Akses Spark ke MinIO"],
    ["nyct-gtfs", "2.x", "Definisi protobuf GTFS-Realtime dan ekstensi NYCT"],
    ["MinIO dan PostgreSQL", "layanan klaster, 16", "*Data lake* (bronze, silver, gold) dan *warehouse* (skema `elt`)"],
  ]),
  ...table("Komponen di Kubernetes dan Alokasi Sumber Daya", [3000, 2000, 1800, 2226], ["Komponen", "Bentuk", "CPU (*request*)", "RAM (*request*/batas)"], [
    ["Job `elt-notebook` (jalur *batch*)", "Job, sekali jalan", "2 vCPU", "3 GiB / 4 GiB"],
    ["`mta-gtfs-producer`", "Deployment", "0,1 vCPU", "128 MiB / 256 MiB"],
    ["`mta-kafka`", "StatefulSet", "0,5 vCPU", "1 GiB / 1,5 GiB"],
    ["`mta-spark-elt` (query Load dan Transform)", "Deployment", "1 vCPU", "2 GiB / 2,5 GiB"],
  ]),

  bab("II", "IMPLEMENTASI ELT PIPELINE"),
  body("Bab ini memaparkan implementasi setiap tahap ELT. Subbab 2.1 sampai 2.3 membahas jalur *batch*, subbab 2.4 membahas jalur *streaming*, subbab 2.5 membahas integrasi seluruh tahap, dan subbab 2.6 membahas pengujian. Seluruh angka pada bab ini berasal dari hasil eksekusi *notebook* `ELT_Pipeline.ipynb` di klaster pada " + R.run_date_id + "."),
  sub("2.1", "Implementasi Extract"),
  sub3("2.1.1", "Sumber Data dan Proses Ekstraksi"),
  body(`Data diambil dari SODA API data.ny.gov dengan HTTP GET tanpa autentikasi. Sebelum ekstraksi, server ditanya *fingerprint* setiap hari dalam satu kueri agregat, yaitu jumlah baris, total \`ridership\`, total \`transfers\`, dan waktu revisi terakhir (\`max(:updated_at)\`). Hasilnya ${n(B.server_days)} hari dengan ${n(B.server_rows)} baris. *Fingerprint* ini dibandingkan dengan *fingerprint* berkas mentah yang aktif di katalog \`elt.raw_ridership_file\`; hari yang baru atau berbeda perlu diekstraksi. Karena data mentah hari lain sudah tersimpan di *target storage*, hanya hari yang berubah yang diambil ulang, sedangkan ETL Minggu 10 harus mengekstraksi ulang seluruh hari pada bulan yang berubah. Pada *run* pertama katalog masih kosong sehingga seluruh ${n(B.days)} hari diekstraksi.`),
  body(`Ekstraksi berjalan paralel dengan ${B.workers} *thread*. Setiap hari diambil dalam halaman berisi paling banyak 500.000 baris yang diurutkan menurut \`:id\`, lalu CSV dibaca dengan skema tetap oleh PyArrow sehingga tipe setiap atribut sama di semua hari. Jumlah baris setiap hari dicocokkan dengan *fingerprint* server; bila berbeda, hari tersebut diambil ulang. Permintaan yang gagal karena HTTP 429, galat 5xx, atau gangguan jaringan diulang dengan jeda eksponensial. Hasil setiap hari ditulis apa adanya sebagai berkas Parquet di area *landing*, yaitu volume sementara di dalam *pod* yang hanya menjadi tempat transit sebelum Load; tidak ada baris atau nilai yang diubah.`),
  body(`Ekstraksi ${n(B.days)} hari selesai dalam ${n(B.extract_min, 1)} menit dan menghasilkan ${n(B.rows)} baris dalam ${n(B.days)} berkas berukuran ${n(B.landing_mb)} MB. Jumlah ini sama persis dengan *fingerprint* server. Keluaran tahap ini ditunjukkan pada ${fref()}.`),
  ...shot("01_extract.png", "Keluaran Tahap Extract di *Notebook*", "Fingerprint server, rencana ekstraksi, dan log ekstraksi"),
  sub3("2.1.2", "Pemeriksaan Awal Data"),
  body(`Pemeriksaan awal dijalankan dengan DuckDB langsung di atas berkas hasil ekstraksi, sebelum data dimuat ke *target storage*. Pemeriksaan ini hanya membaca data untuk mengetahui kondisinya, yaitu jumlah baris dan atribut, tipe data, contoh baris, nilai kosong, serta duplikat persis dan duplikat kunci (kombinasi waktu, kompleks stasiun, metode pembayaran, dan kategori tarif). Ringkasannya tercantum pada ${tref()}, sedangkan keluarannya ditunjukkan pada ${fref()}.`),
  ...table("Ringkasan Kondisi Awal Data Hasil Ekstraksi", [3800, 5226], ["Aspek", "Hasil"], [
    ["Jumlah baris dan atribut", `${n(B.rows)} baris, ${B.cols} atribut`],
    ["Rentang waktu", `${B.first_day_id} sampai ${B.last_day_id} (${n(B.days)} hari)`],
    ["Kompleks stasiun", `${n(B.stations)} kompleks`],
    ["Tipe `ridership` dan `transfers`", `${B.type_before} (desimal), padahal berupa hitungan orang`],
    ["Nilai kosong", `${n(B.missing)} pada seluruh atribut`],
    ["Duplikat persis", `${n(B.dup_rows)} baris`],
    ["Duplikat kunci", `${n(B.dup_keys)} baris`],
    ["Total `ridership`", n(B.total_ridership)],
    ["Total `transfers`", n(B.total_transfers)],
  ]),
  ...shot("02_initial_check.png", "Pemeriksaan Awal: Struktur, Contoh Baris, Nilai Kosong, dan Duplikat", "Keluaran DESCRIBE, contoh baris, dan hitungan nilai kosong serta duplikat"),

  sub("2.2", "Implementasi Load"),
  sub3("2.2.1", "Koneksi dan Struktur Penyimpanan Raw Data"),
  body(`Program terhubung ke MinIO dengan dua cara: boto3 untuk mengunggah dan mendaftar objek, serta ekstensi \`httpfs\` DuckDB untuk membaca dan menulis Parquet langsung di MinIO. Koneksi ke PostgreSQL memakai psycopg 3. Seluruh kredensial dibaca dari variabel lingkungan yang diisi Kubernetes dari Secret sehingga tidak ada kredensial yang tertulis di *notebook*. Data mentah setiap hari disimpan sebagai satu objek dengan pola \`elt/bronze/ridership/YYYY-MM/YYYY-MM-DD/<waktu ekstraksi>.parquet\`. Waktu ekstraksi menjadi bagian nama objek sehingga revisi MTA disimpan sebagai berkas baru dan berkas lama tidak pernah ditimpa. Setiap berkas dicatat di katalog \`elt.raw_ridership_file\` dengan atribut pada ${tref()}.`),
  ...table("Struktur Katalog Data Mentah elt.raw_ridership_file", [2600, 6426], ["Kolom", "Isi"], [
    ["`object_key`", "Lokasi objek di MinIO (kunci utama)"],
    ["`day`", "Tanggal data"],
    ["`rows`, `ridership`, `transfers`, `source_updated_at`", "*Fingerprint* server saat diekstraksi, dasar *run* inkremental"],
    ["`bytes`, `md5`", "Ukuran dan MD5 berkas, untuk membuktikan isi di MinIO identik dengan hasil Extract"],
    ["`extracted_at`, `loaded_at`", "Waktu Extract dan waktu Load"],
    ["`is_current`", "Versi yang dipakai Transform; satu per hari (indeks unik parsial)"],
  ]),
  sub3("2.2.2", "Proses Loading Raw Data"),
  body("Berkas hasil Extract diunggah byte demi byte ke bronze tanpa dibaca ulang atau diubah, paralel dengan enam *thread*. Berkas harian berukuran jauh di bawah 64 MB sehingga diunggah dalam satu bagian; dengan begitu, ETag objek di MinIO sama dengan MD5 isi berkas. Setelah setiap unggahan, ETag dibandingkan dengan MD5 berkas lokal, dan Load dihentikan bila berbeda. Setelah seluruh berkas terunggah, katalog diperbarui dalam satu transaksi: versi lama hari yang sama ditandai `is_current = false`, lalu berkas baru dicatat sebagai versi aktif."),
  body(`Proses Load memuat ${n(B.files_loaded)} berkas mentah (${n(B.bronze_mb, 1)} MB) dalam ${n(B.load_s)} detik. Area *landing* kemudian dihapus, sehingga satu-satunya salinan data mentah adalah bronze di MinIO dan seluruh transformasi membaca dari sana.`),
  sub3("2.2.3", "Pemeriksaan Hasil Penyimpanan"),
  body(`Hasil Load diperiksa dengan membandingkan katalog, daftar objek di MinIO, dan isi yang dibaca kembali oleh DuckDB dari MinIO. Hasilnya tercantum pada ${tref()}: seluruh berkas ditemukan dengan ukuran dan MD5 yang sama, jumlah baris yang dibaca kembali sama dengan hasil Extract untuk setiap hari, dan struktur atributnya tidak berubah. Keluaran *notebook* ditunjukkan pada ${fref()}, sedangkan isi MinIO yang dilihat langsung dengan klien \`mc\` ditunjukkan pada ${fref(2)}.`),
  ...table("Hasil Pemeriksaan Raw Data di Target Storage", [5200, 3826], ["Pemeriksaan", "Hasil"],
    Object.entries(LC).map(([k, v]) => [k, v === "True" ? "Ya" : num(v.replace(/,/g, ""))])),
  ...shot("03_load.png", "Koneksi ke MinIO, Proses Load, dan Pembacaan Kembali Data Mentah", "Log Load, tabel pemeriksaan, dan contoh baris dari MinIO"),
  ...shot("04_minio_bronze.png", "Isi Target Storage MinIO Dilihat dengan Klien mc", "Ukuran prefix elt dan daftar objek bronze"),

  sub("2.3", "Implementasi Transform"),
  sub3("2.3.1", "Inspeksi Data"),
  body(`Transformasi membaca bronze langsung dari MinIO. Inspeksi memakai dua belas aturan kualitas dari bagian IV *notebook* proyek yang diperiksa per bulan dalam satu kueri DuckDB atas ${n(B.stored_rows)} baris mentah; kueri ini selesai dalam ${n(B.inspect_s)} detik. Setiap aturan dilengkapi penjelasan dampaknya bila tidak ditangani. Hasilnya tercantum pada ${tref()} dan ${fref()}. Aturan yang tidak dapat diperbaiki otomatis ditetapkan sebagai aturan penghenti: bila salah satunya dilanggar, *pipeline* berhenti sebelum menulis hasil transformasi. Duplikat kunci pada bronze juga dihitung ulang dan bernilai ${n(B.bronze_dup_keys)}.`),
  ...table("Hasil Inspeksi Dua Belas Aturan Kualitas pada Bronze", [2700, 1550, 4776], ["Aturan", "Pelanggaran", "Dampak bila tidak ditangani"],
    B.inspection.map(([rule, v, impact]) => [`\`${rule}\``, n(v), impact]), { numeric: [1] }),
  ...shot("05_inspection.png", "Hasil Inspeksi Data Mentah di *Notebook*", "Tabel pelanggaran per aturan kualitas"),
  sub3("2.3.2", "Data Cleaning dan Data Transformation"),
  body(`Permasalahan yang ditemukan dan penanganannya tercantum pada ${tref()}. Teknik dipilih berdasarkan permasalahan yang benar-benar ada pada data; aturan lain bernilai nol sehingga tidak memerlukan penanganan, tetapi tetap diperiksa pada setiap *run* untuk data baru.`),
  ...table("Permasalahan Data dan Penanganannya", [2300, 1600, 2600, 2526], ["Masalah", "Atribut", "Penanganan", "Alasan"], [
    [`Satu kompleks tercatat dengan dua moda (${n(B.counts.station_mode_mismatch)} baris)`, "`transit_mode`", "Diganti moda dominan kompleks (*data standardization*)", "Kompleks St George adalah stasiun Staten Island Railway"],
    [`\`transfers\` negatif (${n(B.counts.negative_transfers)} baris)`, "`transfers`", "Diubah menjadi 0 (*invalid value handling*)", "Hitungan orang tidak mungkin negatif; jumlah perubahannya dicatat"],
    ["Hitungan bertipe desimal", "`ridership`, `transfers`", "Diubah ke INTEGER (*data type conversion*)", "Tidak ada pecahan (aturan `non_integer_count` bernilai 0)"],
    [`Jam peralihan DST (${n(B.counts.dst_transition_hour)} baris)`, "`transit_timestamp`", "Tidak dihapus, ditandai `is_dst_transition`", "Datanya asli; menghapusnya menghilangkan penumpang"],
    ["Atribut berulang", "`georeference`", "Dibuang setelah divalidasi (*attribute removal*)", "Isinya sama dengan `latitude` dan `longitude`"],
  ]),
  body(`Transformasi berjalan di dalam storage. Untuk setiap bulan, DuckDB membaca berkas bronze bulan itu dari MinIO, menjalankan kueri pembersihan dan pembentukan fitur, lalu menulis hasilnya kembali ke MinIO sebagai satu berkas silver. Dari silver bulan yang sama dibangun tiga agregat gold bulanan, dan setelah seluruh bulan selesai dibangun dua dimensi dari seluruh silver, seperti pada ${tref()}. Pemrosesan per bulan dipilih karena ${n(B.rows)} baris tidak muat di memori *pod* (batas 4 GiB) bila ditampung sekaligus. Bronze hanya dibaca dan tidak pernah ditulis. Transformasi ${n(B.months)} bulan selesai dalam ${n(B.transform_min, 1)} menit (${fref()}).`),
  ...table("Transformasi yang Diterapkan", [2300, 3600, 3126], ["Teknik", "Hasil", "Tujuan"], [
    ["*Feature creation*", "`date`, `hour_of_day`, `day_of_week`, `is_weekend`, `is_dst_transition` (silver)", "Analisis pola jam dan hari serta fitur model"],
    ["*Data aggregation*", `Penumpang per jam × metode pembayaran (${n(B.written.fact_ridership_hourly)} baris gold)`, "Grafik jam sibuk seluruh jaringan"],
    ["*Data aggregation*", `Penumpang per hari × kompleks stasiun, termasuk OMNY (${n(B.written.fact_ridership_daily_station)} baris gold)`, "Analisis per stasiun dan dataset hasil transformasi"],
    ["*Data aggregation*", `Penumpang per hari × kategori tarif (${n(B.written.fact_ridership_daily_fare_class)} baris gold)`, "Analisis kategori tarif"],
    ["*Attribute transformation*", `\`dim_station\` (${n(B.written.dim_station)} baris) dan \`dim_date\` (${n(B.written.dim_date)} baris)`, "Atribut stasiun dan tanggal tidak diulang di setiap baris fakta"],
  ]),
  body("Dua teknik pada daftar soal tidak diterapkan pada jalur *batch* karena memang tidak diperlukan. *Encoding* atribut kategorikal tidak dilakukan karena kategori (moda, wilayah, metode pembayaran, dan kategori tarif) dibaca sebagai teks oleh analisis dan dashboard. Penggabungan beberapa sumber juga tidak diperlukan karena jalur ini hanya memproses satu *dataset*; penggabungan dua sumber terjadi pada jalur *streaming*, yaitu antara GTFS-Realtime dan jadwal statis GTFS (subbab 2.4.3)."),
  ...shot("06_transform.png", "Proses Transform: Silver dan Gold Ditulis ke MinIO", "Log transformasi, struktur silver, dan contoh baris jam DST"),
  sub3("2.3.3", "Validasi dan Perbandingan Sebelum–Sesudah"),
  body(`Validasi membaca kembali silver dan gold dari MinIO lalu membandingkannya dengan bronze melalui sepuluh pemeriksaan pada ${tref()}; seluruhnya lulus, dan gold hanya disalin ke PostgreSQL bila semuanya lulus. Perbandingan kondisi data mentah dan hasil transformasi tercantum pada ${tref(2)} dan ${fref()}.`),
  ...table("Validasi Hasil Transformasi", [6500, 2526], ["Pemeriksaan", "Hasil"], B.validation.map(([k, v]) => [k, v ? "Lulus" : "Tidak lulus"])),
  ...table("Perbandingan Kondisi Bronze dan Hasil Transformasi", [2400, 3100, 3526], ["Aspek", "Bronze (mentah)", "Silver/gold (hasil transformasi)"],
    B.comparison.map(([k, a, b]) => [k, idn(a), idn(b)])),
  body(`Jumlah baris tidak berubah karena tidak ada baris yang dihapus: tidak ditemukan duplikat maupun baris tidak valid yang harus dibuang. Total \`transfers\` naik dari ${n(B.total_transfers)} menjadi ${n(B.total_transfers_after)} karena ${n(B.counts.negative_transfers)} nilai negatif diubah menjadi 0, sedangkan total \`ridership\` tetap sama persis. Silver memiliki ${B.silver_cols} atribut karena lima fitur turunan ditambahkan dan \`georeference\` dibuang.`),
  ...shot("07_validation.png", "Validasi dan Perbandingan Sebelum–Sesudah Transformasi", "Tabel validasi dan tabel perbandingan bronze dengan silver dan gold"),
  sub3("2.3.4", "Penyimpanan Hasil Transformasi"),
  body(`Silver dan gold sudah tersimpan di MinIO, di prefix yang terpisah dari bronze. Gold yang lolos validasi kemudian disalin ke PostgreSQL skema \`elt\`. Tabel fakta diganti per bulan dengan perintah COPY dalam satu transaksi per bulan, sehingga revisi MTA menggantikan nilai lama dan *pipeline* aman dijalankan ulang tanpa duplikasi; *append* tidak dipilih karena akan menggandakan baris pada *run* ulang. Dimensi diganti seluruhnya, dan jumlah pelanggaran per aturan per bulan serta waktu pembangunan setiap bulan silver dicatat di \`elt.quality_month\` dan \`elt.silver_month\`. Penyimpanan ke PostgreSQL memakan waktu ${n(B.publish_s)} detik. Isi setiap lapisan tercantum pada ${tref()}.`),
  ...table("Isi Lapisan Penyimpanan Setelah Transform", [2900, 3400, 1200, 1526], ["Lapisan", "Lokasi", "Berkas", "MB"],
    B.layers.map((r) => [r[0], `\`${r[1]}\``, n(r[2]), n(r[3], 1)]), { numeric: [2, 3] }),
  body(`Konsistensi diperiksa dengan membandingkan jumlah baris dan total \`ridership\` setiap tabel fakta antara gold di MinIO dan PostgreSQL. Hasilnya tercantum pada ${tref()}: ketiga tabel sama persis (${fref()}). Tabel di skema \`elt\` yang dilihat langsung dengan \`psql\` ditunjukkan pada ${fref(2)}.`),
  ...table("Konsistensi Gold di MinIO dan PostgreSQL", [2350, 1150, 1500, 1550, 1700, 776],
    ["Tabel", "Baris gold", "Baris PostgreSQL", "Total *ridership* gold", "Total *ridership* PostgreSQL", "Sama"],
    B.consistency.map((r) => [`\`${r[0]}\``, n(r[1]), n(r[2]), n(r[3]), n(r[4]), r[5] ? "Ya" : "Tidak"]), { numeric: [1, 2, 3, 4] }),
  ...shot("08_save.png", "Penyimpanan Hasil Transformasi ke PostgreSQL dan Konsistensinya", "Log penyimpanan, isi lapisan, dan tabel konsistensi"),
  ...shot("10_postgres_elt.png", "Tabel Skema elt di PostgreSQL", "Keluaran psql: daftar tabel, katalog data mentah, dan total tabel fakta"),
  body(`Bukti bahwa data mentah tetap tersedia dan terpisah diperoleh dengan mencocokkan ulang katalog dengan MinIO setelah transformasi. Hasilnya pada ${tref()} dan ${fref()}: jumlah berkas, ukuran, MD5, dan jumlah baris bronze sama dengan kondisi setelah Load, artinya tidak ada berkas mentah yang tertimpa atau hilang.`),
  ...table("Kondisi Data Mentah Setelah Load dan Setelah Transform", [4200, 1700, 1700, 1426], ["Pemeriksaan", "Setelah Load", "Setelah Transform", "Sama"],
    B.raw_preserved.map(([k, a, b, same]) => [k, num(a), num(b), same ? "Ya" : "Tidak"]), { numeric: [1, 2] }),
  ...shot("09_raw_preserved.png", "Bukti Data Mentah Tetap Tersedia dan Ekspor Dataset", "Tabel kondisi bronze setelah Load dan setelah Transform, serta ekspor CSV"),
  body(`Dua berkas dataset dilampirkan pada folder *Dataset*. Berkas \`transformed_dataset.csv\` berisi gold harian per kompleks stasiun untuk seluruh riwayat (${n(B.csv_rows)} baris, ${n(B.csv_mb, 1)} MB). Berkas \`raw_dataset.csv\` berisi baris mentah tujuh hari terakhir yang dibaca dari bronze, yaitu ${B.raw_csv_from_id} sampai ${B.raw_csv_to_id} (${n(B.raw_csv_rows)} baris, ${n(B.raw_csv_mb, 1)} MB), karena seluruh data mentah berjumlah ${n(B.rows)} baris; data mentah lengkapnya tetap tersimpan di MinIO.`),

  sub("2.4", "Implementasi Jalur Streaming"),
  sub3("2.4.1", "Extract: Producer dan Apache Kafka"),
  body("*Producer* Python (`mta-gtfs-producer`) mengambil delapan *feed* GTFS-Realtime MTA secara paralel setiap 30 detik dan mengirim setiap *feed* sebagai satu pesan ke topik Kafka `mta-gtfs-stream`. *Key* pesan berisi nama *feed*, *value* berisi *bytes* protobuf, dan *header* `fetched_at` berisi waktu pengambilan. Kafka berjalan sebagai satu *broker* mode KRaft dengan retensi 24 jam. *Producer* dan Kafka sama dengan yang dipakai pada Minggu 10; yang berbeda adalah tahap setelahnya. " +
    `Saat pemeriksaan, topik menyimpan ${n(S.kafka_stored)} pesan (*offset* ${n(S.kafka_low)} sampai ${n(S.kafka_high)}), seperti pada ${fref()}.`),
  ...shot("11_kafka.png", "Topik Kafka dan Log Producer", "Deskripsi topik, offset, dan log producer"),
  body(`Pemeriksaan awal dilakukan langsung pada pesan di Kafka, yaitu data hasil Extract sebelum melewati tahap Load. *Notebook* membaca ${n(S.messages_read)} pesan, yaitu jendela ${n(S.window_msgs)} pesan terakhir yang sudah ditransformasi Spark (${S.window_range}) ditambah 240 pesan sebelumnya untuk menyiapkan *state* transformasi. Setiap pesan memiliki ${S.message_attrs} atribut seperti pada ${tref()}.`),
  ...table("Struktur Pesan GTFS-Realtime di Kafka", [2600, 1500, 4926], ["Atribut pesan", "Tipe", "Isi"], [
    ["`key`", "string", "Nama *feed*, misalnya ACE"],
    ["`value`", "bytes", "Isi *feed* apa adanya (protobuf GTFS-Realtime dengan ekstensi NYCT)"],
    ["*header* `fetched_at`", "string", "Waktu pengambilan oleh *producer* (detik Unix)"],
    ["`partition`, `offset`", "integer", "Posisi pesan di topik"],
    ["`timestamp`", "integer", "Waktu pesan masuk Kafka (milidetik Unix)"],
  ]),
  body(`Isi \`value\` di-*decode* tanpa diubah untuk mengetahui kondisinya. Jendela pemeriksaan berisi ${n(S.entities)} entitas, yaitu ${n(S.trip_updates)} \`trip_update\`, ${n(S.vehicles)} \`vehicle\`, dan ${n(S.alerts_raw)} \`alert\`, dengan ${n(S.stop_time_updates)} prediksi kedatangan. Ditemukan ${n(S.arah_kosong)} perjalanan tanpa arah pada ekstensi NYCT, ${n(S.status_kosong)} kendaraan tanpa status, ${n(S.prediksi_lampau)} prediksi yang sudah lewat, dan ${n(S.snapshot_berulang)} *snapshot* berulang. *Feed* juga tidak memiliki atribut keterlambatan. Contoh pesan, contoh isi \`trip_update\`, dan ringkasan kondisi awal ditunjukkan pada ${fref()}.`),
  ...shot("12_stream_extract.png", "Pemeriksaan Awal Pesan GTFS-RT Hasil Extract di Kafka", "Struktur pesan, contoh pesan, dan ringkasan kondisi awal"),
  sub3("2.4.2", "Load: Data Mentah GTFS-RT ke Bronze"),
  body(`Aplikasi Spark \`mta-spark-elt\` menjalankan dua *query* Structured Streaming dengan *checkpoint* masing-masing. *Query* Load (\`gtfs-raw-load\`) membaca Kafka setiap menit dan menulis setiap pesan ke \`elt/bronze/gtfs-rt/date=YYYY-MM-DD/\` dalam format Parquet tanpa *decode*, pembersihan, atau agregasi. Kolom yang disimpan adalah nama *feed*, *bytes* protobuf asli, partisi, *offset*, dan waktu Kafka, serta *header* \`fetched_at\`. Log \`_spark_metadata\` dan *checkpoint* menjamin setiap pesan ditulis tepat satu kali, dan setiap batch dicatat di \`elt.gtfs_raw_load_batch\`. Jadwal statis GTFS juga dimuat mentah lebih dahulu, satu ZIP per hari, ke \`elt/bronze/gtfs-static/\` dan dicatat beserta MD5-nya di \`elt.gtfs_static_file\`. Data mentah GTFS-RT disimpan selama dua hari sejak dimuat, sesuai rencana kapasitas Minggu 9.`),
  body(`Struktur data mentah GTFS-RT di bronze, sebagaimana dibaca kembali dari MinIO, tercantum pada ${tref()}. Saat pemeriksaan, ${n(S.load_batches)} batch Load telah memuat ${n(S.load_msgs)} pesan ke ${n(S.bronze_files)} berkas Parquet (${n(S.bronze_mb, 1)} MB) pada ${n(S.bronze_dates)} partisi tanggal (${tref(2)}). *Offset* di bronze (${idn(S.bronze_offsets.replace("–", " sampai "))}) berurutan tanpa celah dan tanpa duplikat. Untuk membuktikan data disimpan apa adanya, MD5 \`payload\` di bronze dibandingkan dengan MD5 pesan yang sama di Kafka pada jendela ${S.window_range}: ${n(S.identical)} dari ${n(S.window_kafka)} pesan identik. ZIP jadwal statis yang dimuat mentah tercantum pada ${tref(3)}; isi bronze dan buktinya ditunjukkan pada ${fref()}.`),
  ...table("Struktur Data Mentah GTFS-RT di Bronze", [3000, 2200, 3826], ["Kolom", "Tipe", "Isi"],
    S.raw_schema.map(([c, t]) => [`\`${c}\``, t, {
      feed: "Nama *feed* (*key* pesan)", payload: "*Bytes* protobuf asli (*value* pesan)", kafka_partition: "Partisi Kafka",
      kafka_offset: "*Offset* Kafka", kafka_timestamp: "Waktu pesan masuk Kafka (UTC)", fetched_at: "*Header* waktu pengambilan (detik Unix)",
      date: "Partisi tanggal (UTC) dari waktu Kafka",
    }[c] || ""])),
  ...table("Data Mentah GTFS-RT di Bronze per Tanggal", [1700, 1300, 1000, 1500, 1763, 1763], ["Tanggal (UTC)", "Pesan", "*Feed*", "MB *payload*", "Dari", "Sampai"],
    S.bronze_by_date.map((r) => [r[0], n(r[1]), r[2], n(r[3], 1), r[4].slice(0, 19), r[5].slice(0, 19)]), { numeric: [1, 3] }),
  ...table("ZIP Jadwal Statis GTFS di Bronze", [1800, 4900, 1300, 1026], ["Tanggal layanan", "Objek", "Bytes", "Di MinIO"],
    S.static_files.map((r) => [r[0], `\`${r[1]}\``, n(r[2]), r[3] ? "Ya" : "Tidak"]), { numeric: [2] }),
  ...shot("13_stream_load.png", "Data Mentah GTFS-RT dan Jadwal Statis di Bronze serta Bukti Identik dengan Kafka", "Katalog jadwal statis, ringkasan dan struktur bronze, serta perbandingan MD5 dengan Kafka"),
  sub3("2.4.3", "Transform: Spark Membaca Bronze"),
  body(`*Query* Transform (\`gtfs-transform\`) tidak membaca Kafka sama sekali. Sumbernya adalah berkas bronze yang sudah di-*commit* *query* Load, dibaca melalui log \`_spark_metadata\`, sehingga transformasi selalu berjalan setelah data mentah tersimpan. *Query* ini baru dimulai setelah *query* Load meng-*commit* batch pertamanya. Setiap batch mengurutkan pesan menurut *offset* Kafka, lalu menerapkan aturan transformasi dari modul \`gtfs_transform.py\` dengan jadwal statis yang dibaca dari ZIP di bronze. Permasalahan yang ditangani tercantum pada ${tref()}.`),
  ...table("Permasalahan Data GTFS-Realtime dan Penanganannya", [3000, 3300, 2726], ["Masalah", "Penanganan", "Alasan"], [
    ["*Snapshot* berulang karena *feed* belum diperbarui MTA", "Dilewati (*duplicate removal*)", "Kereta yang sama tidak terhitung dua kali"],
    ["Arah kosong pada ekstensi NYCT", "Diambil dari `trip_id` (`..S`), selain itu `N`", "Agregat dipisah per arah"],
    ["Status kendaraan kosong", "Diisi `IN_TRANSIT_TO`, nilai bawaan GTFS-RT", "Penghitungan kereta yang sedang berhenti"],
    ["Prediksi yang sudah lewat", "Dibuang; dipakai prediksi stasiun berikutnya", "Prediksi lampau bukan informasi baru"],
    ["Tidak ada atribut keterlambatan", "Dihitung dari prediksi dan jadwal statis (*feature creation*)", "Metrik utama analisis keterlambatan"],
    ["Keterlambatan lebih dari 3 jam", "Dikosongkan (*outlier*)", "Bukan perjalanan yang sama"],
    ["Perjalanan tidak ada di jadwal statis", "Keterlambatan kosong, observasi tetap dihitung", "Tidak ada jadwal pembanding"],
    ["`stop_id` berakhiran arah, misalnya `127N`", "Dipotong menjadi kode stasiun `127`", "Agregat per stasiun"],
  ]),
  body(`Agar dapat dibuktikan, *notebook* membaca data mentah jendela pemeriksaan dari bronze dan menjalankan fungsi yang sama dengan yang dijalankan Spark, setelah *state* disiapkan dengan 240 pesan sebelumnya. Hasilnya tercantum pada ${tref()}: ${n(S.trip_updates)} \`trip_update\` menjadi ${n(S.obs)} observasi silver, dan ${S.matched_pct}% observasi memiliki nilai keterlambatan karena perjalanannya cocok dengan jadwal statis. Ketujuh pemeriksaan validasi lulus (${fref()}).`),
  ...table("Perbandingan Data GTFS-Realtime Sebelum dan Sesudah Transformasi", [2400, 3100, 3526], ["Aspek", "Sebelum (data mentah)", "Sesudah (silver dan gold)"],
    S.comparison.map(([k, a, b]) => [k, idn(a), idn(b)])),
  ...shot("14_stream_transform.png", "Transformasi Data Streaming dari Bronze di *Notebook*", "Hasil transformasi, validasi, dan perbandingan sebelum sesudah"),
  sub3("2.4.4", "Penyimpanan Hasil Transformasi dan Konsistensinya"),
  body(`Hasil transformasi disimpan ke lapisan pada ${tref()}. Silver ditulis ke MinIO dengan mode *overwrite* per folder batch sehingga penulisan ulang menghasilkan isi yang sama. Gold memakai *upsert* aditif karena data satu menit dapat tersebar di dua batch; agar penjumlahan tidak terulang ketika Spark memutar ulang batch setelah *restart*, baris log \`batch_id\` ditulis dalam transaksi yang sama dan batch yang sudah tercatat dilewati (*exactly-once*).`),
  ...table("Penyimpanan Hasil Transformasi Jalur Streaming", [3300, 3400, 2326], ["Lokasi", "Isi", "Strategi"], [
    ["MinIO `elt/silver/gtfs-rt/observations/`", "Satu baris per kereta yang masih berjalan per *snapshot*", "*Overwrite* per batch; retensi 14 hari"],
    ["MinIO `elt/silver/gtfs-rt/arrivals/`, `alerts/`", "Kedatangan kereta di stasiun dan gangguan layanan", "*Overwrite* per batch; retensi 14 hari"],
    ["PostgreSQL `elt.gtfs_delay_minute`", "Observasi, keterlambatan, dan kereta berhenti per menit × rute × arah", "*Upsert* aditif; retensi 14 hari"],
    ["PostgreSQL `elt.gtfs_delay_hourly`", "Keterlambatan per jam × stasiun × rute", "*Upsert* aditif"],
    ["PostgreSQL `elt.gtfs_transform_batch`", "Log setiap batch Transform: berkas, *offset*, jumlah baris, durasi", "*Insert*; kunci `batch_id`"],
  ]),
  body(`Saat pemeriksaan, \`elt.gtfs_delay_minute\` berisi ${n(S.pg_minute)} baris dan \`elt.gtfs_delay_hourly\` ${n(S.pg_hourly)} baris. Konsistensi diperiksa untuk ${S.full_minutes} menit lengkap di jendela pemeriksaan: dari ${n(S.keys_compared)} kunci menit × rute × arah, ${n(S.keys_diff)} berbeda antara hasil *notebook* dan gold di PostgreSQL; jumlah observasi per menit di silver sama pada ${S.silver_same} dari ${S.full_minutes} menit; dan ${n(S.arrivals_found)} dari ${n(S.arrival_ids)} kedatangan ditemukan di silver (${fref()} dan ${fref(2)}).`),
  ...shot("15_stream_consistency.png", "Konsistensi Hasil Notebook dengan Silver dan Gold Milik Spark", "Tabel konsistensi per menit"),
  ...shot("16_stream_storage.png", "Silver GTFS-RT di MinIO dan Gold di PostgreSQL", "Ukuran silver per tabel dan keterlambatan per menit"),

  sub("2.5", "Integrasi ELT Pipeline"),
  sub3("2.5.1", "Alur Integrasi dan Logging"),
  body("Pada jalur *batch*, seluruh tahap digabung dalam fungsi `run_elt()` dengan urutan Extract → Load → Transform. Keluaran setiap tahap menjadi masukan tahap berikutnya: *fingerprint* menentukan hari yang diekstraksi, berkas *landing* menjadi masukan Load, dan berkas bronze yang aktif di katalog menjadi satu-satunya masukan Transform. Load hanya berjalan bila Extract berhasil, Transform hanya berjalan setelah data mentah tersimpan dan terbukti identik di MinIO, dan gold hanya disalin ke PostgreSQL bila validasi lulus. Setiap tahap mencatat pesan log, yaitu \"Proses Extract dimulai\", \"Proses Extract selesai\", \"Raw data berhasil dimuat ke storage\", \"Proses Transform dimulai\", \"Data berhasil ditransformasi\", \"Data hasil transformasi berhasil disimpan\", dan \"ELT Pipeline selesai dijalankan\". Setiap *run* juga dicatat di tabel `elt.pipeline_run` beserta tahap tempat kegagalan terjadi."),
  body(`*Run* pertama dijalankan bertahap di *notebook* agar hasil setiap tahap dapat diperiksa: Extract ${n(SEC.Extract)} detik, Load ${n(SEC.Load)} detik, Transform ${n(SEC["Transform (silver dan gold)"])} detik, dan penyimpanan ke PostgreSQL ${n(SEC["Simpan ke PostgreSQL"])} detik. ${secondText} ${thirdText} Log ketiga *run* tercantum pada ${tref()}. Urutan proses juga dibuktikan dari jejak waktu di *target storage*: ${n(B.order_ok)} dari ${n(B.order_total)} bulan silver dibangun setelah seluruh berkas mentah bulan tersebut dimuat (${fref()}).`),
  ...table("Log Eksekusi Pipeline Batch (elt.pipeline_run)", [1900, 950, 700, 1250, 1050, 1250, 1926], ["Mulai (UTC)", "Status", "Hari", "Baris", "Berkas", "Bulan", "Keterangan"],
    B.runs.map((r) => [r[0], r[2], n(r[4]), n(r[5]), n(r[6]), r[7] && r[7] !== "-" ? r[7] : "–", r[8] === "run_elt()" ? "*run* ketiga: `run_elt()`" : (r[8].startsWith("run_elt(") ? `*run* kedua: \`${r[8]}\`` : r[8])]), { numeric: [2, 3, 4] }),
  body(`*Run* kedua juga membuktikan bahwa memuat ulang hari yang sama tidak menimpa data mentah. Hari ${B.refreshed_day_id} kini memiliki ${n(B.versions_n)} berkas di bronze seperti pada ${tref()}: versi lama tetap tersimpan dengan \`is_current = false\`, versi baru menjadi versi aktif, dan keduanya masih ada di MinIO dengan MD5 yang cocok. Jumlah baris tabel fakta sebelum *run* kedua dan ketiga adalah ${n(B.facts_before_runs)} dan sesudahnya ${n(B.facts_after_runs)}, sehingga tidak ada data yang tergandakan.`),
  ...table(`Versi Berkas Mentah Hari ${B.refreshed_day_id} di Bronze`, [3300, 1000, 1800, 850, 1000, 1076], ["Objek", "Baris", "Dimuat (UTC)", "Aktif", "Di MinIO", "MD5 cocok"],
    B.versions.map((r) => [`\`${r[0].replace("elt/bronze/ridership/", "")}\``, n(r[1]), r[2], r[3] ? "Ya" : "Tidak", r[4] ? "Ya" : "Tidak", r[5] ? "Ya" : "Tidak"]), { numeric: [1] }),
  ...shot("18_pipeline_run.png", "Eksekusi Pipeline Batch secara Keseluruhan dan Bukti Urutan Proses", "Keluaran run_elt, log pipeline_run, dan pemeriksaan urutan"),
  body(`Pada jalur *streaming*, *producer*, Kafka, dan aplikasi Spark berjalan sebagai Deployment dan StatefulSet Kubernetes yang dimulai ulang otomatis bila gagal, dan kedua *query* Spark menyimpan *checkpoint* di volume persisten. Saat pemeriksaan, ${n(S.load_batches)} batch Load dan ${n(S.transform_batches)} batch Transform tercatat. *Offset* yang diproses Transform berurutan tanpa celah, tidak ada batch Transform yang melampaui *offset* yang sudah dimuat ke bronze, rata-rata durasi batch Transform ${n(S.avg_batch_s, 2)} detik. Sebanyak ${n(S.catchup_batches)} batch pertama memproses pesan lama yang masih ditahan Kafka saat aplikasi pertama dijalankan; pada ${n(S.steady_batches)} batch kondisi normal sesudahnya, median latensi dari waktu *feed* sampai gold tersimpan di PostgreSQL adalah ${n(S.latency_s)} detik. Log Spark ditunjukkan pada ${fref()}, sedangkan seluruh komponen di Kubernetes ditunjukkan pada ${fref(2)}.`),
  ...shot("17_spark_logs.png", "Log Query Load dan Transform Spark beserta Lognya di PostgreSQL", "Log batch Spark, gtfs_raw_load_batch, dan gtfs_transform_batch"),
  ...shot("19_kubernetes_komponen.png", "Komponen ELT Pipeline di Kubernetes", "kubectl get job, deployment, statefulset, dan pod"),
  sub3("2.5.2", "Diagram Implementasi"),
  body(`Diagram implementasi pada ${fref()} menggambarkan komponen yang benar-benar dijalankan: Job \`elt-notebook\` untuk jalur *batch*, *producer*, Kafka, dan dua *query* Spark untuk jalur *streaming*, lapisan bronze sebagai tempat data mentah, Transform yang membaca bronze, serta silver, gold, PostgreSQL, dan berkas CSV sebagai tempat hasil transformasi. Berbeda dengan diagram arsitektur Minggu 9, diagram ini memuat nama komponen Kubernetes, *library* yang dipakai di setiap tahap, dan mekanisme penyimpanan yang diterapkan.`),
  landscapeFigure(DIAGRAM, "Diagram Implementasi ELT Pipeline", "Diagram implementasi jalur batch dan streaming di klaster laboratorium"),
  sub3("2.5.3", "Hasil Eksekusi Keseluruhan dan Pemanfaatannya"),
  body(`Eksekusi *notebook* di klaster memakan waktu total ${n(R.total_min)} menit, dengan ${n(B.extract_min, 1)} menit di antaranya untuk Extract yang dibatasi kecepatan SODA API. Seluruh sel berjalan tanpa galat: ${n(B.rows)} baris mentah dimuat ke bronze, ditransformasi menjadi ${n(B.months)} bulan silver dan gold, lalu ${n(B.facts_written)} baris fakta disalin ke PostgreSQL. Jalur *streaming* berjalan terus-menerus selama eksekusi tersebut dan tetap berjalan setelahnya.`),
  body(`Hasil ELT dimanfaatkan oleh dashboard Streamlit (\`mta-app\`) yang berjalan di klaster yang sama dan membaca PostgreSQL dengan akun baca-saja. Di bagian atas dashboard terdapat pilihan sumber data dengan tiga opsi: *pipeline* ELT harian kelompok (CronJob \`mta-batch-elt\`, skema \`public\`, diperbarui setiap hari), hasil *notebook* ETL Minggu 10 (skema \`etl\`), dan hasil *notebook* ELT Minggu 11 (skema \`elt\`). Karena ketiga sumber memakai nama tabel gold yang sama, tampilan yang sama dapat dipakai untuk membandingkan hasil ETL dan ELT. Untuk dua sumber *notebook*, dashboard juga menampilkan waktu *run* terakhir karena datanya tidak diperbarui otomatis.`),
  body(`${fref()} menunjukkan ringkasan penumpang dari sumber ELT Minggu 11. ${fref(2)} menunjukkan log *run* \`elt.pipeline_run\`, yaitu run pertama, run kedua \`run_elt(force_days=1)\`, dan run ketiga yang tidak menemukan hari berubah, beserta temuan kualitas data per bulan.`),
  ...shot("22_dashboard_ringkasan.png", "Dashboard Streamlit: Ringkasan Penumpang dari Hasil ELT Minggu 11", "Pilihan sumber data, ringkasan penumpang, dan grafik penumpang harian menurut metode pembayaran", { maxHeightIn: 5.6 }),
  ...shot("23_dashboard_pipeline.png", "Dashboard Streamlit: Log Run ELT dan Temuan Kualitas Data", "Tabel run notebook ELT dan temuan kualitas data per bulan", { maxHeightIn: 7.0 }),

  sub("2.6", "Testing dan Validation"),
  body(`Pengujian dijalankan di bagian akhir setiap jalur pada *notebook*. Hasil pengujian jalur *batch* tercantum pada ${tref()}, sedangkan jalur *streaming* pada ${tref(2)}. Sebanyak ${allPassed} dari ${allTests} pengujian berhasil.`),
  ...table("Hasil Pengujian Jalur Batch", [1300, 1900, 2200, 2700, 926], ["Tahapan", "Aspek yang diuji", "Hasil yang diharapkan", "Hasil aktual", "Status"], idnRows(B.tests)),
  ...table("Hasil Pengujian Jalur Streaming", [1300, 1900, 2200, 2700, 926], ["Tahapan", "Aspek yang diuji", "Hasil yang diharapkan", "Hasil aktual", "Status"], idnRows(S.tests)),
  body(`Jumlah data pada setiap tahap tercantum pada ${tref()} untuk jalur *batch* dan ${tref(2)} untuk jalur *streaming*.`),
  ...table("Jumlah Data pada Setiap Tahap Jalur Batch", [2600, 2000, 4426], ["Tahapan", "Jumlah baris", "Keterangan"], idnRows(B.row_flow), { numeric: [1] }),
  body("Jumlah baris setelah Extract, setelah Load, dan di silver sama karena data mentah dimuat utuh dan pembersihan tidak menghapus baris. Jumlah baris gold dan PostgreSQL lebih kecil karena keduanya berisi agregat, sesuai rancangan Minggu 9. Tidak ada data yang hilang: total `ridership` sama persis antara bronze, silver, gold, PostgreSQL, dan *fingerprint* server untuk setiap hari."),
  ...table("Jumlah Data pada Setiap Tahap Jalur Streaming (Jendela Pemeriksaan)", [2600, 2400, 4026], ["Tahapan", "Jumlah", "Keterangan"], idnRows(S.row_flow)),
  body("Pada jalur *streaming*, jumlah pesan setelah Extract dan setelah Load sama karena setiap pesan Kafka disalin utuh ke bronze. Satu pesan berisi satu *snapshot* *feed* dengan ratusan perjalanan, sehingga Transform menghasilkan ribuan observasi silver; agregasi per menit × rute × arah meringkasnya menjadi gold yang jumlah barisnya sama dengan isi PostgreSQL."),
  ...shot("20_tests.png", "Hasil Pengujian, Jumlah Data, dan Perbandingan dengan ETL di *Notebook*", "Tabel pengujian batch, jumlah baris per tahap, dan perbandingan ETL dengan ELT"),
  ...shot("21_stream_tests.png", "Integrasi dan Hasil Pengujian Jalur Streaming di *Notebook*", "Ringkasan integrasi, tabel pengujian streaming, dan ringkasan total"),

  bab("III", "ANALISIS DAN KESIMPULAN"),
  sub("3.1", "Evaluasi Keberhasilan Implementasi"),
  body(`Implementasi ELT dinilai berhasil. Pada jalur *batch*, seluruh riwayat ${n(B.days)} hari (${n(B.rows)} baris) diekstraksi dengan jumlah baris yang sama persis dengan *fingerprint* server, dimuat utuh ke bronze dengan MD5 yang identik, ditransformasi dari bronze menjadi silver dan gold tanpa kehilangan data, dan salinan gold di PostgreSQL sama dengan gold di MinIO. Data mentah tetap tersedia dan tidak tertimpa setelah transformasi, memuat ulang hari yang sama menghasilkan versi baru tanpa menimpa versi lama, setiap bulan silver terbukti dibangun setelah data mentahnya dimuat, dan fungsi \`run_elt()\` menjalankan seluruh tahap dari awal sampai akhir. Pada jalur *streaming*, pesan GTFS-Realtime disalin apa adanya ke bronze, lalu Spark mentransformasinya dari bronze dengan latensi median ${n(S.latency_s)} detik, dan hasil *notebook* sama persis dengan silver dan gold milik Spark. Sebanyak ${allPassed} dari ${allTests} pengujian berhasil.`),
  body(`Perbedaan implementasi ETL Minggu 10 dan ELT Minggu 11 tercantum pada ${tref()}. Hasil akhir kedua pendekatan sebanding: ${etlText} Perbedaannya terletak pada alur pemrosesan. ETL menyimpan hanya hasil akhir, sehingga revisi MTA atau perubahan aturan transformasi mengharuskan ekstraksi ulang dari sumber. ELT menyimpan data mentah lebih dahulu, sehingga revisi hanya memerlukan ekstraksi hari yang berubah dan perubahan aturan cukup dijalankan ulang dari bronze. Konsekuensinya, ELT memerlukan ruang penyimpanan tambahan untuk data mentah (${n(B.bronze_mb, 1)} MB untuk ridership) dan pengelolaan versi serta retensi data mentah.`),
  ...table("Perbedaan Implementasi ETL dan ELT", [2700, 3163, 3163], ["Aspek", "ETL (Minggu 10)", "ELT (Minggu 11)"],
    B.approach.map(([k, a, b]) => [k, a, idn(b)])),
  sub("3.2", "Kendala yang Ditemukan"),
  body("Kendala pertama adalah akses Spark ke MinIO. Konektor S3A (`hadoop-aws` 3.5.0) secara bawaan menarik AWS SDK v2 dalam bentuk satu berkas *bundle* berukuran ratusan megabita; *pod* uji coba dihentikan Kubernetes karena melampaui batas penyimpanan sementara 2 GiB. Masalah ini diatasi dengan mengecualikan *bundle* tersebut dan hanya memakai modul SDK yang diperlukan (`s3`, `s3-transfer-manager`, dan `sts`) yang berukuran sekitar 40 MB."),
  body("Kendala kedua berkaitan dengan urutan data mentah jalur *streaming*. Pada percobaan awal, bronze GTFS-RT dipartisi per jam sehingga satu batch Load yang melewati pergantian jam menghasilkan dua berkas. Bila kedua berkas tersebut dibaca Transform dalam urutan terbalik, *snapshot* yang lebih lama dapat dianggap berulang dan terbuang. Partisi kemudian diubah menjadi per tanggal, data uji *streaming* diulang dari awal, dan pengujian *offset* berurutan tanpa celah membuktikan bahwa Transform memproses data mentah sesuai urutan aslinya." +
    (bronzeFirst ? ` Selain itu, pada saat pertama dijalankan, *query* Load membaca seluruh pesan yang masih ditahan Kafka, termasuk pesan sejak ${bronzeFirst} karena Kafka menghapus pesan per segmen log; batas Load per batch dinaikkan agar ketertinggalan ini terkejar sebelum pemeriksaan, dan retensi bronze dihitung sejak data dimuat.` : "")),
  body("Kendala ketiga adalah ukuran data jalur *batch* yang dibaca langsung dari MinIO. Transformasi dan validasi dijalankan per bulan atau sebagai kueri agregat agar tidak menampung seluruh baris di memori, dan penghitungan duplikat memakai *hash* 64-bit yang diperiksa ulang dengan nilai aslinya. Pada uji cepat juga ditemukan bahwa DuckDB otomatis menambahkan kolom `year` dan `month` dari nama folder silver; pembacaan partisi otomatis tersebut dimatikan agar struktur silver sesuai rancangan."),
  sub("3.3", "Kesimpulan"),
  body(`Rancangan ELT Minggu 9 berhasil diimplementasikan menjadi *pipeline* yang berjalan di klaster Kubernetes laboratorium dengan urutan Extract → Load → Transform. Jalur *batch* memuat ${n(B.rows)} baris data penumpang dari SODA API ke bronze MinIO tanpa perubahan, lalu DuckDB mentransformasinya di atas storage menjadi silver dan gold serta ${n(B.facts_written)} baris fakta di PostgreSQL. Jalur *streaming* menyalin pesan GTFS-Realtime apa adanya ke bronze dan mentransformasinya dengan Spark menjadi silver di MinIO dan gold di PostgreSQL dengan jaminan *exactly-once*. Data mentah tetap tersedia dan terpisah dari hasil transformasi, dan ${allPassed} dari ${allTests} pengujian menunjukkan bahwa data yang tersimpan sesuai dengan sumber dan hasil transformasi.`),
];

const reference = (text) => new Paragraph({
  children: runs(text), alignment: AlignmentType.LEFT,
  indent: { left: 720, hanging: 720 }, spacing: { after: 160, line: 276 },
});
content.push(
  unnumbered("DAFTAR PUSTAKA"),
  reference("Amazon Web Services. *AWS SDK for Java 2.x Developer Guide*. https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/"),
  reference("Apache Software Foundation. *Apache Kafka Documentation*. https://kafka.apache.org/documentation/"),
  reference("Apache Software Foundation. *Hadoop-AWS Module: Integration with Amazon Web Services* (Hadoop 3.5). https://hadoop.apache.org/docs/current/hadoop-aws/tools/hadoop-aws/index.html"),
  reference("Apache Software Foundation. *Structured Streaming Programming Guide* (Apache Spark 4.2). https://spark.apache.org/docs/latest/streaming/"),
  reference("DuckDB Foundation. *DuckDB Documentation: httpfs Extension and S3 API Support*. https://duckdb.org/docs/"),
  reference("Google. *GTFS Realtime Reference*. https://gtfs.org/documentation/realtime/reference/"),
  reference("Metropolitan Transportation Authority. *MTA Real-Time Data Feeds*. https://api.mta.info"),
  reference("Metropolitan Transportation Authority. *MTA Subway Hourly Ridership: Beginning 2025*. https://data.ny.gov/d/5wq4-mkjj"),
  reference("MinIO, Inc. *MinIO Object Storage Documentation*. https://min.io/docs/minio/kubernetes/upstream/"),
  reference("Reis, J., & Housley, M. (2022). *Fundamentals of Data Engineering*. O'Reilly Media."),
  reference("Varrazzo, D., dkk. *Psycopg 3 Documentation*. https://www.psycopg.org/psycopg3/docs/"),
);

// ---------- Table of contents ----------
fs.writeFileSync(path.join(__dirname, "toc11_entries.json"), JSON.stringify(toc, null, 2));
fs.writeFileSync(path.join(__dirname, "table11_checks.json"), JSON.stringify(tableChecks, null, 2));
const tocPage = [
  new Paragraph({ alignment: AlignmentType.CENTER, spacing: { after: 360 },
    children: [new TextRun({ text: "DAFTAR ISI", bold: true, size: 28 })] }),
  ...toc.map((e) => new Paragraph({
    tabStops: [{ type: TabStopType.RIGHT, position: CONTENT_W, leader: LeaderType.DOT }],
    indent: { left: [0, 567, 1134][e.level] },
    spacing: { before: e.level ? 0 : 120, after: 40, line: 276 },
    children: [new InternalHyperlink({ anchor: e.anchor, children: [
      ...runs(e.text, { bold: e.level === 0 || undefined }),
      new TextRun({ children: [new Tab(), TOC_PAGES[e.text] || "0"], bold: e.level === 0 || undefined })] })],
  })),
];

const pageFooter = () => new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
  children: [new TextRun({ children: [PageNumber.CURRENT], size: 22 })] })] });
const page = (start, formatType) => ({ size: PAGE, margin: MARGIN, pageNumbers: { start, formatType } });

function contentSections() {
  const out = [];
  let chunk = [];
  const flush = () => {
    if (!chunk.length) return;
    const first = out.length === 0;
    out.push({ properties: { type: SectionType.NEXT_PAGE,
      page: { size: PAGE, margin: MARGIN, pageNumbers: first ? { start: 1, formatType: NumberFormat.DECIMAL } : { formatType: NumberFormat.DECIMAL } } },
      footers: { default: pageFooter() }, children: chunk });
    chunk = [];
  };
  for (const item of content.flat()) {
    if (item && item.landscape) {
      flush();
      out.push({ properties: { type: SectionType.NEXT_PAGE, verticalAlign: VerticalAlignSection.CENTER,
        page: { size: { ...PAGE, orientation: PageOrientation.LANDSCAPE }, margin: MARGIN, pageNumbers: { formatType: NumberFormat.DECIMAL } } },
        footers: { default: pageFooter() }, children: item.landscape });
    } else {
      chunk.push(item);
    }
  }
  flush();
  return out;
}

const doc = new Document({
  creator: "Kelompok Smile",
  title: "Dokumentasi Implementasi ELT Pipeline Data MTA Subway",
  styles: {
    default: { document: { run: { font: FONT, size: 24 } } },
    paragraphStyles: [
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 28, bold: true, color: "000000" },
        paragraph: { alignment: AlignmentType.CENTER, spacing: { before: 0, after: 480, line: LINE }, keepNext: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 24, bold: true, color: "000000" },
        paragraph: { spacing: { before: 240, after: 120, line: LINE }, keepNext: true, outlineLevel: 1 } },
      { id: "Heading3", name: "Heading 3", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 24, bold: true, italics: false, color: "000000" },
        paragraph: { spacing: { before: 180, after: 100, line: LINE }, keepNext: true, outlineLevel: 2 } },
    ],
  },
  numbering: { config: [
    { reference: "numbers", levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT,
      style: { paragraph: { indent: { left: 720, hanging: 360 } } } }] },
  ] },
  sections: [
    { properties: { page: { size: PAGE, margin: MARGIN } }, children: cover },
    { properties: { type: SectionType.NEXT_PAGE, page: page(1, NumberFormat.LOWER_ROMAN) },
      footers: { default: pageFooter() }, children: tocPage },
    ...contentSections(),
  ],
});

Packer.toBuffer(doc).then((buf) => { fs.writeFileSync(OUT, buf); console.log(`wrote ${OUT} (${buf.length} bytes)`); });
