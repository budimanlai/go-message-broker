# CLAUDE.md

Panduan untuk AI agent (Claude Code dan lainnya) yang bekerja di repo **go-message-broker**: library Go untuk RabbitMQ, Redis Pub/Sub, dan Database polling, dengan EventBus di atasnya. Library ini dipakai untuk data penting (misalnya pembayaran), jadi pesan hilang, pesan diproses ganda tanpa disadari, dan proses crash adalah bug serius.

## Laporan code review (`reports/`)

Code review dilakukan oleh agent lain memakai [prompts/code-review.md](prompts/code-review.md). Hasilnya disimpan di:

| Folder | Isi |
|---|---|
| `reports/open/review-yymmddhhmm.md` | Laporan baru yang **perlu ditindaklanjuti** |
| `reports/close/review-yymmddhhmm.md` | Laporan yang temuannya sudah diperbaiki |

**Di awal sesi, cek `reports/open/*.md`.** Jika ada laporan di sana, beri tahu manusia: nama filenya, dan ringkasan jumlah temuan per tingkat keparahan.

**Wajib konfirmasi manusia sebelum mengerjakan laporan.** Jangan mulai memperbaiki apa pun dari `reports/open/` sebelum manusia menyatakan laporan itu (atau temuan tertentu di dalamnya) perlu dikerjakan.

Setelah dikonfirmasi:

1. **Verifikasi setiap temuan ke kode** sebelum memperbaikinya. Laporan dibuat oleh model lain dan bisa salah: cek lokasi, kutipan kode, dan skenarionya, termasuk klaim tentang perilaku library pihak ketiga (cek source-nya di module cache). Sampaikan ke manusia temuan mana yang valid, mana yang tidak, dan alasannya.
2. **Perbaiki temuan yang valid**, dan tambahkan regression test untuk masing-masing. Pastikan test-nya **gagal di kode sebelum perbaikan** dan lulus sesudahnya (misalnya dengan menjalankannya di `git worktree` dari commit lama).
3. Saran (best practice) hanya dikerjakan jika masuk akal; sebutkan mana yang dikerjakan dan mana yang tidak.
4. Perbarui `docs/` dan `CHANGELOG.md` (bagian `[Unreleased]`).
5. Jalankan unit test dan integration test (lihat di bawah). Semua harus lulus tanpa SKIP dan tanpa data race.
6. Setelah perbaikan selesai, pindahkan laporan dengan `git mv reports/open/<file> reports/close/<file>`. Nama file tidak diubah.
7. Commit hanya jika manusia memintanya.

## Testing

```bash
go build ./... && go vet ./... && go vet -tags integration ./...
go test -race -count=1 ./...          # unit test
scripts/integration-test.sh           # integration test terhadap service sungguhan di Docker
```

- Panduan lengkap: [docs/testing.md](docs/testing.md).
- `scripts/integration-test.sh` memakai container `gmb-test-*` dari `docker-compose.test.yml` dengan port non-default, lalu mematikannya lagi. `KEEP=1` membiarkan container tetap hidup, dan `RUN=<regex>` menjalankan test tertentu saja.
- **Jangan menyentuh container lain** di mesin (RabbitMQ, Redis, PostgreSQL milik pengguna). Beberapa test me-restart dan mematikan paksa container yang namanya ada di `GMB_RABBIT_CONTAINER` / `GMB_REDIS_CONTAINER`, jadi kedua variabel itu hanya boleh diarahkan ke container `gmb-test-*`.
- Integration test wajib dijalankan dengan `-p 1` (script sudah melakukannya).

## Konvensi

- Dokumentasi (`docs/`, `README.md`, `CHANGELOG.md`, `RELEASE.md`) ditulis dalam bahasa Indonesia. Komentar kode dalam bahasa Inggris.
- `CHANGELOG.md` mengikuti Keep a Changelog. Breaking change ditandai **Breaking**.
- Delivery bersifat at-least-once: perubahan tidak boleh membuat pesan bisa hilang. Handler pengguna dianggap idempotent.
- Payload dan header pesan berasal dari publisher yang tidak tepercaya.
