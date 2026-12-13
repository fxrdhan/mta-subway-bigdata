# Delapan pertanyaan untuk mart ELT

Hasil berasal dari pengulangan pertama skala penuh. Semua berkas memuat maksimal sepuluh baris. Tanda panjang berarti tidak ada nilai pembanding. Kueri dapat dijalankan sendiri di PostgreSQL setelah [memuat arsip](../../README.md#memakai-snapshot).

## 01 · Jumlah setiap tabel

Bandingkan tabel fisik dengan jumlah yang dicatat saat pemuatan.

[SQL](../../sql/analysis/01_counts.sql) · [CSV](01_counts.csv)

| relation | actual_rows | logged_rows | difference |
| --- | --- | --- | --- |
| dim_date | 59 | 59 | 0 |
| dim_fare | 12 | 12 | 0 |
| dim_station | 428 | 428 | 0 |
| fact_ridership_detail | 3517710 | 3517710 | 0 |
| fact_station_hour | 597660 | 597660 | 0 |
| station_features | 597660 | 597660 | 0 |

Keenam tabel cocok dengan log. Selisih nol juga berlaku untuk kedua tingkat fakta.

## 02 · Kunci yatim

Uji tiga foreign key melalui LEFT JOIN.

[SQL](../../sql/analysis/02_orphans.sql) · [CSV](02_orphans.csv)

| details | missing_date | missing_station | missing_fare |
| --- | --- | --- | --- |
| 3517710 | 0 | 0 | 0 |

Ketiga jumlah yatim nol. Seluruh detail memiliki tanggal, kompleks dan kategori tarif yang dikenal.

## 03 · KPI bulanan

Hitung total dan rata-rata per hari.

[SQL](../../sql/analysis/03_monthly.sql) · [CSV](03_monthly.csv)

| month | days | rides | transfers | daily_mean |
| --- | --- | --- | --- | --- |
| 2026-01 | 31 | 101897556 | 5426944 | 3287017.94 |
| 2026-02 | 28 | 96638102 | 5133125 | 3451360.79 |

Januari mencatat 101.897.556 perjalanan. Februari memiliki 96.638.102 dalam tiga hari lebih sedikit.

## 04 · Sepuluh kompleks teratas

Urutkan volume dari yang terbesar dengan ID sebagai pemecah seri.

[SQL](../../sql/analysis/04_top.sql) · [CSV](04_top.csv)

| station_complex_id | station_complex | borough | rides |
| --- | --- | --- | --- |
| 611 | Times Sq-42 St/Port Authority Bus Terminal (1,2,3,7,A,C,E,N,Q,R,W,S) | Manhattan | 7051566 |
| 610 | Grand Central-42 St (4,5,6,7,S) | Manhattan | 5519533 |
| 607 | 34 St-Herald Sq (B,D,F,M,N,Q,R,W) | Manhattan | 3884056 |
| 602 | 14 St-Union Sq (4,5,6,L,N,Q,R,W) | Manhattan | 3613027 |
| 164 | 34 St-Penn Station (A,C,E) | Manhattan | 3068774 |
| 628 | Fulton St (2,3,4,5,A,C,J,Z) | Manhattan | 3025563 |
| 318 | 34 St-Penn Station (1,2,3) | Manhattan | 2648747 |
| 614 | 59 St-Columbus Circle (1,A,C,B,D) | Manhattan | 2584078 |
| 447 | Flushing-Main St (7) | Queens | 2237383 |
| 616 | Jackson Hts-Roosevelt Av/74 St-Broadway (7,E,F,M,R) | Queens | 2220788 |

Kompleks 611 teratas dengan 7.051.566 perjalanan. Delapan posisi pertama ada di Manhattan.

## 05 · Pertumbuhan dengan LAG

Bandingkan total dan rata-rata terhadap bulan sebelumnya.

[SQL](../../sql/analysis/05_growth.sql) · [CSV](05_growth.csv)

| month | rides | prior | total_change_pct | daily_change_pct |
| --- | --- | --- | --- | --- |
| 2026-01-01 | 101897556 | — | — | — |
| 2026-02-01 | 96638102 | 101897556 | -5.16 | 5.00 |

Total Februari turun 5,16%, tetapi rata-rata hariannya naik 5,00%. Januari tidak punya acuan sebelumnya.

## 06 · Peringkat per wilayah

Ambil dua peringkat teratas di setiap wilayah memakai ROW_NUMBER.

[SQL](../../sql/analysis/06_rank.sql) · [CSV](06_rank.csv)

| borough | station_complex_id | station_complex | rides | pos |
| --- | --- | --- | --- | --- |
| Bronx | 604 | 161 St-Yankee Stadium (4,B,D) | 689017 | 1 |
| Bronx | 434 | 3 Av-149 St (2,5) | 658224 | 2 |
| Brooklyn | 617 | Atlantic Av-Barclays Ctr (2,3,4,5,B,D,N,Q,R) | 1702146 | 1 |
| Brooklyn | 120 | Bedford Av (L) | 1470181 | 2 |
| Manhattan | 611 | Times Sq-42 St/Port Authority Bus Terminal (1,2,3,7,A,C,E,N,Q,R,W,S) | 7051566 | 1 |
| Manhattan | 610 | Grand Central-42 St (4,5,6,7,S) | 5519533 | 2 |
| Queens | 447 | Flushing-Main St (7) | 2237383 | 1 |
| Queens | 616 | Jackson Hts-Roosevelt Av/74 St-Broadway (7,E,F,M,R) | 2220788 | 2 |
| Staten Island | 501 | St George (SIR) | 297240 | 1 |
| Staten Island | 502 | Tompkinsville (SIR) | 24236 | 2 |

Atlantic Av-Barclays Ctr memimpin Brooklyn tanpa masuk daftar sepuluh terbesar kota.

## 07 · Rata-rata bergerak

Bandingkan sepuluh tanggal terakhir terhadap rerata tujuh hari berjalan.

[SQL](../../sql/analysis/07_moving.sql) · [CSV](07_moving.csv)

| service_date | rides | moving_7d |
| --- | --- | --- |
| 2026-02-28 | 2878710 | 3073899.43 |
| 2026-02-27 | 4129254 | 3055884.29 |
| 2026-02-26 | 4437195 | 2981470.86 |
| 2026-02-25 | 4200666 | 2936160.14 |
| 2026-02-24 | 3539949 | 2913339.86 |
| 2026-02-23 | 861364 | 2959850.71 |
| 2026-02-22 | 1470158 | 3209366.86 |
| 2026-02-21 | 2752604 | 3325788.57 |
| 2026-02-20 | 3608360 | 3344380.86 |
| 2026-02-19 | 4120020 | 3414614.86 |

Volume 23 Februari sebesar 861.364 jauh di bawah rerata 2.959.850,71. Jendela menghaluskan fluktuasi harian.

## 08 · Wilayah dan jenis hari

Gabungkan fakta dengan dua dimensi dan bandingkan rerata per hari.

[SQL](../../sql/analysis/08_cross.sql) · [CSV](08_cross.csv)

| borough | is_weekend | days | rides | rides_per_day |
| --- | --- | --- | --- | --- |
| Bronx | f | 42 | 11463002 | 272928.62 |
| Bronx | t | 17 | 2181008 | 128294.59 |
| Brooklyn | f | 42 | 36865420 | 877748.10 |
| Brooklyn | t | 17 | 8421922 | 495407.18 |
| Manhattan | f | 42 | 88782297 | 2113864.21 |
| Manhattan | t | 17 | 21622174 | 1271892.59 |
| Queens | f | 42 | 23636169 | 562765.93 |
| Queens | t | 17 | 5242190 | 308364.12 |
| Staten Island | f | 42 | 283415 | 6747.98 |
| Staten Island | t | 17 | 38061 | 2238.88 |

Di kelima wilayah, rata-rata akhir pekan lebih rendah dari hari kerja. Manhattan tetap teratas.
