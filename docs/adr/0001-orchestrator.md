# ADR 0001 — ai-orchestrator V1: integrasi, state, dan gerbang

- **Status:** diterima (langkah 1).
- **Tanggal:** 2026-12-10
- **Rencana:** [docs/planning/](../planning/PRD.md); deviasi dari blueprint r1: [TECHNICAL_DESIGN §9](../planning/TECHNICAL_DESIGN.md).

## Konteks

V5 diparkir sampai ada alur multi-langkah nyata. Pada 2026-12-10 pemilik menetapkan alur itu: **software factory
CoffeTip** — issue GitHub berlabel (dipicu n8n) → architect (AI) → builder (AI menulis unified diff) → qa
(agent-runner `test` + patch; merah → technician memperbaiki, maks 2 putaran) → security (AI review) → review
manusia. Setelah approve, n8n (bukan orkestrator) yang
membuka PR/komentar dengan token GitHub yang sudah ada. Pipeline: [examples/pipelines.json](../../examples/pipelines.json).

Prinsip pemilik: contek pola teruji, jangan bereksperimen. Setiap keputusan menyebut rujukannya.

## Keputusan

1. **Pelaksana lewat gateway HTTP (D1, disetujui pemilik).** Orkestrator memanggil `POST/GET/DELETE` gateway
   ai-queue-worker (`/v1/jobs`) dan agent-runner (`/v1/runs`). NATS dipakai hanya untuk state orkestrator sendiri
   (KV `ORCH_RUNS`, `ORCH_LEADER`). Alasan: job `cancelled` tidak terbit di `jobs.*.completed`/DLQ; logika cancel dan
   kebijakan data hanya ada di kode ai-queue-worker yang tidak boleh di-import. Rujukan: Netflix Conductor (pelaksana
   terpisah di balik API), idempotent consumer (dedup per `job_id` di KV pelaksana).
2. **State machine deterministik murni** (`machine.decide`), satu tes per baris tabel. Rujukan: AWS Step Functions
   (Task/Timeout/Retry/Catch), Temporal (timeout → cancel → retry; hasil basi diabaikan), Kubernetes controller
   (rekonsiliasi dari state tersimpan).
3. **Retry hanya setelah child lama terkonfirmasi berhenti** (fase `stopping`, status `needs_attention` bila tidak
   terkonfirmasi) (D4). `retries` default 0, maks 2 (D5).
4. **Run membawa snapshot pipeline + hash** (D6); **idempotensi create** dengan fingerprint (D7).
5. **Retensi (D2, default, bisa diubah pemilik):** `ORCH_RUNS` tanpa TTL bucket; run terminal dihapus setelah
   30 hari; run aktif tidak pernah dihapus.
6. **Gerbang manusia lewat tombol Telegram via n8n (D12, keputusan pemilik).** Konsekuensi yang diterima: n8n
   memegang key ber-scope `runs:approve`, sehingga keamanan gerbang = keamanan n8n + bot Telegram. Kendali:
   - klien terpisah `n8n-approve` dengan scope **hanya** `runs:approve` (bukan key pemicu `n8n`), dipakai satu
     workflow callback Telegram saja;
   - workflow itu wajib memeriksa `chat_id`/`from.id` Telegram = pemilik sebelum memanggil approve/reject, dan
     mengirim id itu di `comment` → tercatat di `decision` dan `history`;
   - orkestrator tetap tidak pernah merge/push/deploy; approve hanya melanjutkan run.
7. **Langkah `ai` boleh mengambil input dari beberapa sumber** (`input_from` = daftar; `"run"` atau langkah
   otomatis sebelumnya). Dibutuhkan factory: builder perlu issue + rencana architect; security perlu issue + diff +
   hasil qa.
8. **Technician: loop perbaikan terbatas di langkah agent (keputusan pemilik 2026-12-10).** Langkah agent boleh
   punya blok `repair` (AI). Tes merah (`checks_failed`) → technician menulis diff baru dari issue + diff terakhir +
   ringkasan tes → langkah agent diulang dengan diff itu, maksimal `max_rounds` (factory: 2, batas skema 3). Putaran
   habis → `failed checks_failed`. Ini satu-satunya loop di V1 dan batasnya keras (ikut anggaran waktu run).
   Rujukan: AWS Step Functions Catch → state perbaikan → kembali ke Task dengan penghitung putaran (Choice), dan pola
   "retry with remediation". Nama technician bisa dirujuk langkah sesudahnya = diff terakhir (fallback ke diff
   builder bila technician tidak pernah jalan).

## Konsekuensi

- Langkah 5 (repo ai-queue-worker) mengecil: user NATS untuk KV `ORCH_*` saja + klien gateway `orchestrator`
  (kind lokal) di config runtime.
- Kompatibilitas dengan gateway dibuktikan hanya oleh E2E dengan image dipin (langkah 6).
- Risiko D12 diterima pemilik; bisa diperketat nanti (approve hanya lewat HTTP pemilik) tanpa mengubah state machine.
