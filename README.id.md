# gatewayprobe

Alat uji end-to-end untuk sistem IoT, ditulis dalam YAML. Satu skenario bisa mengirim data sensor lewat MQTT, lalu memeriksa hasilnya di Kafka, database, dan REST API. Alat ini juga bisa memutus jaringan, menjatuhkan gateway, atau menjalankan seratus gateway sekaligus, lalu memastikan tidak ada data yang hilang.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.svg">
  <img src="docs/images/overview-light.svg" alt="gatewayprobe sends readings to the MQTT broker and checks MQTT, Kafka, the database and the REST API">
</picture>

Kalau skenario gagal, laporannya menampilkan semua pesan yang dikirim dan diterima dalam satu garis waktu. Dari situ terlihat di bagian mana data hilang atau berubah.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/report-dark.png">
  <img src="docs/images/report-light.png" alt="Report with 1 of 17 scenarios failed. A trace shows the messages in MQTT, Kafka, SQL and HTTP on one time axis">
</picture>

Gambar di atas dari pengujian sungguhan dengan bug yang sengaja dipasang. Data lama dari gateway datang terlambat. Kedua data sampai ke Kafka dan database, tetapi API menampilkan data lama (5.1) sebagai yang terbaru, padahal seharusnya 6.5. Jadi bug-nya ada di API.

Status: versi 0.2, masih awal. Format YAML-nya masih bisa berubah.

## Mencoba

Butuh JDK 17 atau lebih baru dan Docker. Contohnya berupa backend kecil untuk memantau tambak udang.

```sh
git clone https://github.com/fabiannabil1/gatewayprobe.git
cd gatewayprobe
./mvnw package
docker compose -f examples/pond/compose.yaml up -d --build --wait
java -jar probe/target/gatewayprobe-0.2.0-all.jar run examples/pond/scenarios
```

Buka `gatewayprobe-report/report.html` untuk melihat hasilnya.

Untuk melihat alat ini menangkap bug, nyalakan salah satu bug yang sudah disiapkan (`dedupe`, `boundary`, `validation`, `late`, atau `outage`), lalu jalankan lagi skenarionya:

```sh
POND_FAULT=dedupe docker compose -f examples/pond/compose.yaml up -d --wait
```

Hapus semuanya dengan `docker compose -f examples/pond/compose.yaml down`.

## Memakainya dengan AI

Agen AI yang bisa menjalankan perintah, misalnya Claude Code, bisa menulis dan menjalankan skenario sendiri. Tambahkan ini ke `AGENTS.md` atau `CLAUDE.md` di proyekmu:

```md
Integration tests use gatewayprobe. Before writing or running them, read the output of
`java -jar gatewayprobe-0.2.0-all.jar guide`. Scenarios are in `scenarios/`. Run them only against the local test stack.
```

Lalu minta, misalnya, "buat test untuk alarm salinitas, termasuk nilai batasnya". Agen membaca `guide`, memeriksa tulisannya dengan `validate --json`, lalu membaca hasil `run --json`. Alat ini sendiri tidak memanggil layanan AI dan tidak butuh API key. Tetap periksa skenario buatan AI sebelum dipakai.

## Catatan

Pakai lingkungan uji, bukan produksi: skenario mengirim pesan sungguhan, dan laporannya memuat isi pesan.

Daftar langkah, konfigurasi, dan batasannya ada di [README bahasa Inggris](README.md).
