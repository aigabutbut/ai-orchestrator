# Rencana implementasi — ai-orchestrator V1

**Syarat mulai:** terpenuhi 2026-12-10 — alur nyata = factory CoffeTip, D1 dan D12 diputuskan pemilik (ADR 0001). Satu PR per langkah; tidak ada PR yang mencampur
langkah. Setiap PR menyebut pola rujukannya (prinsip repo).

Urutan dan ketergantungan:

```text
0 (selesai) ─▶ 1 ─▶ 2 ─▶ 3 ─▶ 4 ─┐
                                 ├─▶ 6 ─▶ 7
              5 (repo aqw) ──────┘
```

Langkah 5 bisa dikerjakan paralel setelah 1 (tidak menyentuh repo ini). Langkah 6 butuh 4 dan 5.

## 0. Kerangka repo — SELESAI

PR #1 (merged 2026-12-09): paket 0.0.1, CI ruff + pytest (py3.11–3.13), README, `docs/design.md`. Tidak ada kerja.

## 1. Spesifikasi teruji (tanpa I/O) — SELESAI (PR #4, termasuk technician)

- **Cakupan:** ADR orkestrator; model pydantic pipeline + run; loader + validasi `PIPELINES_FILE` + hash; fungsi
  murni `decide()` yang mengimplementasikan STATE_MACHINE §4–§7.
- **File:** `pyproject.toml` (+`pydantic>=2`), `docs/adr/0001-orchestrator.md` (keputusan D1–D14 yang disetujui),
  `src/ai_orchestrator/models.py`, `pipelines.py`, `machine.py`, `tests/test_models.py`, `tests/test_pipelines.py`,
  `tests/test_machine.py`, `examples/pipelines.json`.
- **Ketergantungan:** OK pemilik untuk D1/D2/D12.
- **Tes:** satu tes per baris R1–R32 + setiap baris "transisi tidak sah" + event basi (table-driven); validasi
  pipeline (setiap aturan CONTRACTS §4 punya kasus gagal); hash stabil terhadap urutan key; anggaran run;
  pola `child_id` ≤ 128 & lolos `JOB_ID_PATTERN`; properti: tidak ada urutan event yang membuat dua attempt aktif
  (tes acak sederhana, seed tetap).
- **Gagal bila:** ada baris tabel tanpa tes; `decide` melakukan I/O atau membaca jam sendiri (jam = argumen).
- **Selesai:** CI hijau; ADR disetujui.
- **Rollback:** revert PR (tidak ada runtime).
- **Di luar cakupan:** KV, HTTP, adapter, API.

## 2. Store + engine (dengan fake) — SELESAI (PR #5, #6)

- **Cakupan:** `RunStore` di atas JetStream KV (create, get, update CAS, list non-terminal, delete CAS);
  salinan `KvLease`; `Engine` (putaran pemindai: lease → list → observe → decide → CAS → aksi; retry CAS maks 5×;
  sweep retensi).
- **File:** `src/ai_orchestrator/store.py`, `lease.py` (salinan, header sumber+commit), `engine.py`,
  `tests/fakes.py` (KV in-memory dengan revisi/CAS, adapter palsu yang bisa diprogram), `tests/test_engine.py`,
  `tests/test_store.py`, `tests/test_lease.py` (salinan tes lease asli yang relevan).
- **Ketergantungan:** 1. Dependency `nats-py` (versi sama dengan ai-queue-worker).
- **Tes:** FS-01..03, 05..10, 12..15 dan 17 di level unit dengan fake (ACCEPTANCE_TESTS §3); crash injection di
  setiap titik putaran (sebelum/sesudah CAS, sebelum/sesudah aksi); dua engine pada satu fake KV.
- **Gagal bila:** ada jalur yang menulis tanpa CAS; aksi dijalankan sebelum CAS sukses.
- **Selesai:** CI hijau; `store` juga dites terhadap nats-server asli (job CI `e2e` baru, pola ai-queue-worker:
  unduh binary `nats-server` versi dipin).
- **Rollback:** revert PR.
- **Di luar cakupan:** HTTP gateway nyata, API.

## 3. Adapter gateway — SELESAI (PR #7)

- **Cakupan:** `AiGateway`, `AgentGateway` (CONTRACTS §5–6) memakai `httpx`; pemetaan kode HTTP/status →
  hasil bertipe; `fetch_output` + verifikasi sha256; key dari file.
- **File:** `src/ai_orchestrator/adapters.py`, `tests/test_adapters.py` (server HTTP palsu dengan respons yang
  **disalin dari bentuk** `job_view`/`run_view` gateway @ `ac716d9`).
- **Ketergantungan:** 2 (tipe hasil dipakai engine).
- **Tes:** setiap kode respons (200/202/400/401/403/404/409/503/timeout) untuk dispatch/status/cancel; agent
  `passed=false`; status tak dikenal → `Transient` + log.
- **Catatan:** tes ini **bukan** bukti kompatibilitas; bukti ada di langkah 6.
- **Rollback:** revert PR.
- **Di luar cakupan:** adapter n8n/Hermes/OpenClaw/OpenBot.

## 4. API, proses, metrik, image — SELESAI (PR #8)

- **Cakupan:** `api.py` (aiohttp, sama dengan gateway pelaksana), auth Bearer + scope, `__main__.py` (config,
  start/stop, SIGTERM), `metrics.py` (RELIABILITY §5), `Dockerfile`, `deploy/docker-compose.yml` (contoh, bukan
  stack live), CI: docker build + smoke test + publish GHCR (pola ai-queue-worker).
- **File:** `src/ai_orchestrator/{api,__main__,metrics,config}.py`, `tests/test_api.py`, `Dockerfile`,
  `deploy/docker-compose.yml`, `deploy/.env.example`, `.github/workflows/ci.yml`.
- **Ketergantungan:** 3.
- **Tes:** 401/403/400/404/409/201/200 (idempoten `run_id`, fingerprint beda); approve/reject di status salah;
  service menolak start tanpa `ORCH_CLIENTS_JSON` atau dengan `PIPELINES_FILE` tidak valid; `/healthz` tanpa auth.
- **Rollback:** revert PR; belum ada deployment.
- **Di luar cakupan:** deploy ke VM 100.

## 5. User NATS (repo ai-queue-worker) — SELESAI (ai-queue-worker PR #38)

- **Cakupan:** user `aiq-orchestrator` di `docker-compose.nats.yml` (izin CONTRACTS §7, mode `auth` + `open`
  tetap jalan); skrip admin buat bucket `ORCH_RUNS` (tanpa TTL, history 1) dan `ORCH_LEADER`; sandi acak bila
  env kosong (pola `NATS_SUPERVISOR_PASSWORD`).
- **File (repo ai-queue-worker):** `docker-compose.nats.yml`, `scripts/ensure_orchestrator_kv.py`,
  `tests/e2e/test_auth*.py` (user ini bisa KV `ORCH_*`, ditolak publish `jobs.ai.kind.general` dan tulis
  `$KV.AI_JOB_STATE.x`).
- **Ketergantungan:** 1 (nama bucket final).
- **Rollback:** revert PR; user baru tidak dipakai siapa pun sampai langkah 7.
- **Di luar cakupan:** rollout ke NATS live (langkah 7, berizin).

## 6. E2E kontrak — SELESAI (PR #9, #12)

- **Realisasi:** pelaksana dipin lewat **commit source** ai-queue-worker (`AQW_REF` di CI, sama dengan commit yang
  menerbitkan image `sha-…`) dan dijalankan dengan helper E2E repo itu sendiri (`tests/e2e/e2e_stack.py`), bukan
  container: lebih ringan, kode identik dengan image. Sandbox agent-runner memakai Docker asli runner CI (Q7: bisa).
- **Tercakup:** E-7 (+E-1: technician nyata, approve), FS-03/04 (ai + agent), FS-08 + FS-10, FS-11, FS-16, FS-17
  + Q12, FS-18, E-3 (cancel saat proses, slot dilepas), E-4 (tombstone saat gateway mati), E-6 (kill -9 20 kali).
  FS-09 bagian E (sinyal cancel diblok → berhenti lewat KV) dites di repo pelaksana (ai-queue-worker
  `test_inflight_cancel_without_signal_*`), tidak diulang di sini.

- **Cakupan:** CI menjalankan nats-server (auth) + gateway & worker ai-queue-worker **image dipin** + fake LLM
  (server HTTP kecil OpenAI-compatible, bisa diatur lambat/menolak putus) + agent-runner **image dipin**
  (butuh Docker di runner CI; bila terlalu berat → Q7) + orkestrator dari source.
- **File:** `tests/e2e/conftest.py`, `tests/e2e/test_contract.py`, `tests/e2e/fake_llm.py`, job CI `e2e`.
- **Ketergantungan:** 4, 5 (config NATS diambil dari ai-queue-worker tag yang dipin).
- **Tes:** FS-03, 04, 08, 09, 10, 11, 16, 17, 18 versi nyata + pipeline contoh ai → agent → human sampai
  `succeeded`.
- **Rollback:** revert PR.
- **Di luar cakupan:** homelab.

## 7. Rollout homelab (berizin)

- **Prasyarat:** alur nyata pertama sudah dipilih (Q1); OK pemilik untuk setiap langkah operasional.
- **Urutan:** (1) redeploy stack 1 dengan user `aiq-orchestrator` (NATS restart ±2 dtk); (2) skrip buat bucket;
  (3) klien `orchestrator` di `GATEWAY_CLIENTS_JSON` stack 1/2 (`kinds: ["*"]`); (4) stack Portainer
  `ai-orchestrator` di VM 100; (5) Gatus check `/healthz`; (6) uji 1 run pipeline nyata dengan input non-sensitif,
  lalu uji cancel dan approve; (7) n8n memicu alur nyata; amati ≥ 20 run (PRD §4).
- **Rollback:** hapus stack orkestrator; hapus klien `orchestrator` dari `GATEWAY_CLIENTS_JSON`; user NATS boleh
  tetap (tidak dipakai). Bucket `ORCH_*` boleh dibiarkan atau dihapus admin. Tidak ada perubahan pada stream/KV
  pelaksana.
- **Selesai:** metrik PRD §5 terpenuhi; backup compose/env dicatat di runbook.

## Definition of Done (setiap PR)

- CI hijau (ruff + pytest; E2E bila ada).
- Setiap perilaku baru punya tes; tabel transisi dan matriks kegagalan tetap 1:1 dengan tes.
- Pola rujukan disebut di PR.
- Tidak ada secret di diff/log; tidak ada perubahan runtime homelab di luar langkah 7.
- Dokumen `docs/planning/` diperbarui bila kontrak berubah.
