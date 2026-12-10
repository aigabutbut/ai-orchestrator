# PRD — ai-orchestrator V1

**Status:** parkir V5 **dibuka** 2026-12-10: alur nyata pertama = software factory CoffeTip (Q1). Keputusan pemilik di
[ADR 0001](../adr/0001-orchestrator.md).
**Tanggal:** 2026-12-10. **Dasar:** blueprint r1 (`docs/design.md`) + pemeriksaan kode ai-queue-worker `main` @ `ac716d9`
(v3.11.1). Definisi kanonik nama status, error code, dan field ada di [STATE_MACHINE.md](STATE_MACHINE.md) dan
[CONTRACTS.md](CONTRACTS.md); dokumen ini merujuk ke sana.

Klasifikasi: **MUST** (wajib untuk kebenaran/keamanan V1), **SHOULD**, **COULD**, **LATER** (di luar V1).

## 1. Masalah

Operator homelab (dan n8n sebagai pemicu) suatu saat butuh alur AI **multi-langkah lintas pelaksana**, misalnya
architect (ai-queue-worker) → qa (agent-runner) → review manusia. Kalau alur itu dirakit di n8n, beberapa hal
tidak terjamin: state run tidak aman saat restart, timeout/retry/cancel per langkah tidak ada lintas antrean, dan
tidak ada persetujuan manusia yang tercatat. Biaya membiarkannya: run setengah jadi yang hilang diam-diam, langkah
yang jalan dobel (dua attempt bersamaan di GPU yang sama), atau persetujuan yang tidak bisa diaudit.

## 2. Bukti

- **Tidak ada bukti teramati** bahwa masalah ini sedang terjadi (keputusan pemilik 2026-12-10: "tidak ada").
- Bukti yang **melemahkan**: agent dispatch n8n sukses 249/249 dan idle sejak 2026-12-03; pabrik CoffeTip
  berjalan di n8n tanpa masalah state/retry/persetujuan yang tercatat.
- **Asumsi — perlu validasi lewat alur multi-langkah nyata pertama:** n8n tidak memadai untuk alur ≥ 2 langkah
  lintas pelaksana yang butuh state tahan restart, retry/cancel per langkah, atau gerbang manusia.
- Bahan teknis yang **terverifikasi di kode** (menurunkan biaya, bukan membuktikan kebutuhan): gateway HTTP
  ai-queue-worker (`POST/GET/DELETE /v1/jobs`) dan agent-runner (`POST/GET/DELETE /v1/runs`) sudah idempoten per
  `job_id`, punya cancel terkonfirmasi (200/202/409), dan kebijakan data (`data_class`, klien per-kind) sudah
  ditegakkan di gateway.

## 3. Pengguna

- **Utama:** pemilik/operator homelab yang menjalankan alur AI multi-langkah dan menyetujui hasil akhirnya.
- **Sistem:** n8n (memicu run lewat HTTP, membaca hasil dengan polling).
- **Bukan untuk:** pengguna publik / multi-tenant; pembuat alur bercabang/paralel; siapa pun yang butuh deploy atau
  merge otomatis.

## 4. Hipotesis

Kami percaya **orkestrator run linier yang durable** akan membuat **alur AI multi-langkah lintas pelaksana selesai
dengan benar meski ada restart, timeout, atau hasil ganda** bagi **operator homelab (dipicu n8n)**.
Kami tahu kami benar bila **alur nyata pertama berjalan ≥ 20 run** dengan: 0 langkah dobel, 0 run hilang, 0 data
`sensitive` ke cloud, semua uji kegagalan berakhir di status terminal atau `needs_attention` yang eksplisit, dan
≤ 1 campur tangan manual per 20 run di luar gerbang review. (Angka 20: TBD — perlu validasi saat alur nyata ada.)

## 5. Metrik keberhasilan

| Metrik | Target | Cara ukur |
|---|---|---|
| Langkah dieksekusi dobel (dua attempt aktif bersamaan) | 0 | uji E2E + audit `history` run (attempt baru hanya setelah child lama terminal) |
| Run non-terminal yang hilang | 0 | rekonsiliasi KV `ORCH_RUNS` vs log `run created` |
| Data `sensitive` ke rute cloud | 0 | gateway 403 tercatat; E2E skenario 18 |
| Run `needs_attention`/`failed` tanpa sebab | 0 | field `error.code` wajib terisi |
| Campur tangan manual di luar gerbang | ≤ 1 / 20 run | hitung `needs_attention` / run |

## 6. Cakupan

### MVP (V1) — kebutuhan fungsional

| # | Kebutuhan | Kelas |
|---|---|---|
| F1 | Pipeline linier dari `PIPELINES_FILE`, validasi ketat saat start (gagal = service tidak start) | MUST |
| F2 | Run terikat ke **snapshot** definisi pipeline + `pipeline_hash`; perubahan file tidak mengubah run berjalan | MUST |
| F3 | Buat run idempoten: `run_id` + fingerprint request; isi beda → 409 | MUST |
| F4 | Langkah berurutan; state (langkah, attempt, child) di KV NATS, setiap tulis CAS | MUST |
| F5 | Lanjut otomatis setelah restart / ganti leader, tanpa langkah dobel | MUST |
| F6 | Timeout per langkah → hentikan child → **konfirmasi berhenti** → baru retry; tak terkonfirmasi → `needs_attention` | MUST |
| F7 | Retry eksplisit per langkah (default 0, maks 2) dengan backoff + jitter; anggaran waktu run divalidasi statis | MUST |
| F8 | Cancel run eksplisit (KV dulu, lalu child) | MUST |
| F9 | Gerbang manusia: approve/reject dengan scope key terpisah + jejak audit (siapa, kapan, komentar) | MUST |
| F10 | Dua adapter: ai-queue-worker dan agent-runner, lewat gateway HTTP masing-masing | MUST (butuh OK pemilik, TECHNICAL_DESIGN §9 D1) |
| F11 | Mapping input/output antar-langkah (`input_from`, `patch_from`); output besar disimpan sebagai referensi | MUST |
| F12 | `data_class` default `sensitive`, tidak bisa diturunkan setelah run dibuat; rute cloud hanya untuk run `normal` lewat `fallback_kind` (Q5, 2026-12-10) | MUST |
| F13 | HTTP API Bearer: create/get/cancel/approve/reject + `/healthz` | MUST |
| F14 | Satu leader aktif (lease KV); kebenaran tetap dari CAS per run | MUST (replika standby: SHOULD) |
| F15 | Metrics Prometheus + log terstruktur + alert lewat Gatus | SHOULD |
| F16 | Validasi `kind` pipeline terhadap `GET /v1/routes` gateway saat start | SHOULD |
| F17 | Technician: langkah agent merah → AI memperbaiki diff → langkah agent diulang, maks `max_rounds` (factory: 2) | MUST (keputusan pemilik) |

### Kebutuhan non-fungsional

| # | Kebutuhan | Kelas |
|---|---|---|
| N1 | Tidak ada database/infra baru: state di NATS JetStream KV yang sudah ada | MUST |
| N2 | Tidak meng-import kode ai-queue-worker; kontrak dijaga E2E dengan image yang dipin | MUST |
| N3 | Tidak pernah merge, push ke main, atau deploy | MUST |
| N4 | Secret tidak pernah masuk log, KV, atau respons API | MUST |
| N5 | Skala homelab: ≤ 50 run aktif; reaksi ≤ 1 interval pemindai (default 5 dtk) | SHOULD |
| N6 | Memori ≤ 128 MB, 1 container | SHOULD |

### Di luar cakupan

- Percabangan, paralel, loop umum — linier cukup; satu-satunya loop adalah perbaikan technician yang terbatas (F17).
- Scheduler umum — n8n memegang jadwal.
- Autoscaler; deploy/merge otomatis.
- Adapter n8n, Hermes kanban, OpenClaw, OpenBot — LATER, bukan dependensi.
- LLM yang memutuskan transisi state — state machine deterministik.
- ~~Rute cloud / eskalasi lokal→cloud dari orkestrator~~ — ditarik ke V1 sebagai fallback opt-in (OPEN_QUESTIONS Q5).
- Event sourcing penuh dan event `ai.events.run.*` — LATER (belum ada pembaca; audit cukup di record run).
- Saga/kompensasi — LATER.
- Callback/webhook hasil ke n8n — LATER (n8n polling dulu).
- Resolusi `needs_attention` selain cancel (mis. `resume`) — LATER.

## 7. Kriteria penerimaan (ringkas; rinci di [ACCEPTANCE_TESTS.md](ACCEPTANCE_TESTS.md))

1. Semua baris tabel transisi ([STATE_MACHINE.md](STATE_MACHINE.md) §4) punya tes dan lulus.
2. 18 skenario kegagalan ([RELIABILITY_AND_SECURITY.md](RELIABILITY_AND_SECURITY.md) §1) punya tes; skenario
   yang menyentuh kontrak lintas repo lulus di E2E dengan image ai-queue-worker dan agent-runner yang **dipin**.
3. Run tidak pernah punya dua child aktif untuk langkah yang sama.
4. Run aktif tidak pernah hilang karena retensi.
5. Tanpa key / key salah → 401; scope salah → 403; transisi tidak sah → 409.

## 8. Milestone

| # | Milestone | Hasil yang terlihat | Status | Rencana |
|---|---|---|---|---|
| 0 | Kerangka repo | repo + CI hijau | complete (PR #1) | — |
| 1 | Spesifikasi teruji | tabel transisi + model + validasi pipeline dites, tanpa I/O | complete (PR #4) | IMPLEMENTATION_PLAN §1 |
| 2 | Engine tahan crash | run lanjut benar setelah crash di setiap titik (fake) | complete (PR #5) | §2 |
| 3 | Bicara ke pelaksana | adapter gateway ai-queue-worker + agent-runner | complete (PR #7) | §3 |
| 4 | Bisa dipicu n8n | API + image + compose | complete (PR #8) | §4 |
| 5 | Izin NATS | user `aiq-orchestrator` (KV milik sendiri saja) | complete (aqw PR #38) | §5 |
| 6 | Kontrak terbukti | E2E dengan image pelaksana yang dipin | in-progress | §6 |
| 7 | Dipakai nyata | factory CoffeTip, ≥ 20 run, metrik §5 terpenuhi | pending | §7 |

## 9. Pertanyaan terbuka

Lihat [OPEN_QUESTIONS.md](OPEN_QUESTIONS.md). Yang bisa mengubah cakupan: Q1 (alur nyata pertama), Q2 (integrasi
lewat gateway HTTP vs NATS langsung), Q4 (siapa yang boleh approve), Q5 (cloud).

## 10. Risiko

| Risiko | Kemungkinan | Dampak | Mitigasi |
|---|---|---|---|
| Dibangun tanpa pemakai nyata | tinggi | kode mati | parkir sampai syarat terpenuhi; milestone 7 = alur nyata |
| Kontrak gateway bergeser | sedang | adapter rusak diam-diam | E2E dengan image dipin; naik pin = PR sendiri |
| Child tetap jalan setelah cancel | sedang | GPU dobel / hasil terlambat | retry hanya setelah konfirmasi terminal; selain itu `needs_attention` |
| Referensi output kedaluwarsa (KV pelaksana 7 hari) saat menunggu review | sedang | langkah sesudah gerbang gagal | output ≤ 32 KB inline; selebihnya `input_unavailable` eksplisit |
| Key approve bocor ke n8n | rendah | persetujuan tanpa manusia | scope `runs:approve` terpisah, tidak diberikan ke n8n |

---
*Status: DRAFT — requirements. Rencana implementasi: [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md).*
