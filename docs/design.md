# Desain ai-orchestrator (r1)

**Status:** PARKIR DIBUKA (2026-12-10, keputusan user): alur nyata pertama = **software factory CoffeTip**
(issue berlabel → architect → builder → qa → security → review manusia). Langkah 1 dikerjakan. Rencana yang
berlaku sekarang: [docs/planning/](planning/PRD.md) dan [ADR 0001](adr/0001-orchestrator.md); dokumen r1 ini
disimpan sebagai sejarah.
Sebelumnya: DIPARKIR (syarat buka: alur nyata ≥ 2 langkah lintas pelaksana yang butuh state tahan restart,
retry/cancel per langkah, atau gerbang manusia). Sebelumnya lagi: RANCANGAN. Implementasi tiap langkah dimulai setelah OK pemilik. Repo dibuat 2026-12-10
(publik).
**Asal:** keputusan user 2026-12-10: "mulai rancang V5 jadikan service terpisah dengan repo yg terpisah" +
keputusan sebelumnya "n8n gak usah di gantikan … nnt kedepan hermes kanban dan openbot pun bisa jadi bagian dari
orchestrasi" + "contek saja pola yang sudah ada dan sudah teruji, jangan bereksperimen yg aneh2".
Menggantikan rencana "Agent Lifecycle Controller" (V5) di ai-queue-worker; desain dasarnya dipakai ulang dari sana.

## 1. Apa dan bukan apa

- **Apa:** service yang menjalankan **run multi-langkah** (mis. architect → builder → qa → security → review
  manusia) di atas NATS, dengan state tahan restart, timeout/retry/cancel per langkah, dan gerbang manusia.
- **Pelaksana pluggable** lewat adapter. v1: `ai-queue-worker` (rute AI) dan `agent-runner`. Berikutnya: n8n
  (webhook), lalu kandidat Hermes kanban / openbot / OpenClaw (belum dicoba; bukan dependensi).
- **Bukan:** pengganti n8n. n8n tetap memegang jadwal, webhook, integrasi (Gmail, Telegram, pabrik, agent
  dispatch) dan menjadi **pemicu** run (`POST /v1/runs`) serta penerima hasil.
- **Bukan:** scheduler (Langkah 10 ditunda), autoscaler, atau apa pun yang merge/push ke main/deploy.

## 2. Kenapa repo terpisah

- Siklus rilis sendiri; ai-queue-worker tetap fokus antrean + worker + gateway + Supervisor.
- Kontrak antar-repo = **subject NATS + JSON** yang sudah didokumentasikan di ai-queue-worker (ADR 0001: event
  job, cancel, lease). Orchestrator **tidak meng-import kode** ai-queue-worker.
- Konsekuensi yang diterima:
  - Model JSON (job, hasil, DLQ, event) ditulis ulang kecil di orchestrator, dijaga oleh **tes kontrak E2E** yang
    menjalankan image ai-queue-worker yang dipin.
  - Helper lease (`ai_common/lease.py`, ±100 baris) disalin dengan catatan sumber + commit asal.
  - Config NATS (user, ACL) tetap di `ai-queue-worker/docker-compose.nats.yml` karena NATS ada di stack 1. User
    `aiq-orchestrator` ditambahkan lewat PR di ai-queue-worker.

## 3. Pola yang dicontek (wajib disebut di PR)

| Kebutuhan | Pola | Rujukan |
|---|---|---|
| State run tahan restart + riwayat | event history + state di penyimpanan durable | Temporal/Cadence |
| Definisi alur | state machine deklaratif (JSON), linier | AWS Step Functions (Task, Retry, Catch, TimeoutSeconds) |
| Pelaksana terpisah | worker/task per tipe, orkestrator memanggil | Netflix Conductor |
| Tulis state lalu kirim pesan | transactional outbox + relay | microservices.io "Transactional outbox" |
| Id anak deterministik, kirim ulang aman | idempotent consumer | microservices.io "Idempotent consumer" |
| Kompensasi (nanti, bila perlu) | saga orkestrasi | microservices.io "Saga" |
| Satu pemimpin | lease KV + fencing | sudah dipakai: `ai_common.lease` (ADR 0001 §1) |

Yang custom **hanya** lapisan kebijakan homelab yang sudah ada di ai-queue-worker (slot GPU, lokal→cloud,
kuota, `data_class`) — orchestrator cukup meneruskan field job, tidak mengatur ulang.

## 4. Desain

### 4.1 Pipeline (file, bukan API)
`PIPELINES_FILE` (JSON), dimuat saat start, divalidasi ketat:
```json
{"coffeetip-agent": {"steps": [
  {"name": "architect", "target": "ai", "kind": "heavy", "timeout_s": 900, "retries": 1},
  {"name": "qa", "target": "agent", "task": "test", "input_from": "architect", "timeout_s": 1800, "retries": 0},
  {"name": "review", "gate": "human"}
]}}
```
- v1 **linier**: tanpa percabangan, paralel, atau loop.
- `target`: `ai` (ai-queue-worker) | `agent` (agent-runner); nanti `n8n`.
- `data_class` dan `routing` diteruskan dari run → job anak; run tanpa `data_class` = `sensitive` (tidak pernah
  ke cloud), sama dengan aturan worker.

### 4.2 State run
- KV `ORCH_RUNS` (TTL 30 hari), satu key per run, setiap tulis **CAS**.
- Status: `created → running(step i, attempt a) → awaiting_review → succeeded | failed | cancelled`.
- **Tabel transisi** (state × event → aksi) ditulis sebagai data di kode dan **dites per baris** — ini
  spesifikasinya.
- Riwayat: event `ai.events.run.<status>` di stream `AI_EVENTS` yang sudah ada (best-effort, seperti event job).

### 4.3 Dispatch (outbox)
1. CAS state baru: `step i`, `attempt a`, `child_id = run-<run_id>-<step>-<a>`, `dispatched=false`.
2. Publish job anak ke subject pelaksana, `Nats-Msg-Id = child_id`.
3. CAS `dispatched=true`.
- Loop pemindai (leader saja) mem-publish ulang state `dispatched=false` berumur > 30 dtk. Aman karena worker /
  agent-runner idempotent per job_id.

### 4.4 Hasil anak
- Durable terpisah per stream (satu durable hanya bisa di satu stream):
  - `AI_JOBS`: `jobs.ai.completed` + `jobs.ai.dlq`;
  - `AGENT_JOBS`: `jobs.agent.completed` + `jobs.agent.dlq`.
- Hasil untuk `child_id` yang **bukan** anak aktif run (basi, ganda, tak berurutan) → ack lalu abaikan.
- Hasil besar memakai `result_ref` yang sudah ada (orchestrator menyimpan referensi, bukan isi).

### 4.5 Timeout, retry, cancel
- Pemindai: langkah lewat `timeout_s` → kirim `ai.control.cancel` (kontrak 8b) untuk `child_id` → retry
  (`attempt+1`, id baru) atau `failed`.
- `POST /v1/runs/{id}/cancel` → state `cancelled` dulu (KV = sumber kebenaran), lalu sinyal cancel ke anak aktif.

### 4.6 Gerbang manusia
- Run berhenti di `awaiting_review` sampai `POST /v1/runs/{id}/approve|reject` (Bearer). Orchestrator **tidak
  pernah** merge, push ke main, atau deploy.

### 4.7 Adapter (kontrak)
```text
dispatch(run, step, child_id) -> None   # idempotent: kirim ulang dengan child_id sama aman
cancel(child_id, reason) -> None        # best-effort; KV run tetap sumber kebenaran
parse_result(msg) -> (child_id, ok, output|result_ref|error) | None
```
v1 hanya dua adapter NATS (ai-queue-worker, agent-runner). Adapter n8n (webhook keluar + callback
`POST /v1/callbacks/{child_id}` ber-key) menyusul saat ada pipeline yang memerlukannya.

### 4.8 API HTTP (Bearer, ADR 0001 §6)
`POST /v1/runs` (`{pipeline, input, data_class?, run_id?}` — `run_id` dari klien = idempotensi pemicu n8n),
`GET /v1/runs` (daftar ringkas, scope `runs:read`), `GET /v1/runs/{id}`, `POST /v1/runs/{id}/cancel|approve|reject`, `GET /healthz`. Service menolak start tanpa key.

### 4.9 Operasi
- Image `ghcr.io/aigabutbut/ai-orchestrator`, stack Portainer di VM 100, 1 replika (leader lease
  `ORCH_LEADER`; replika kedua = standby).
- User NATS `aiq-orchestrator`: publish subject rute + `jobs.agent.run` + `ai.control.cancel` +
  `ai.events.run.>`; durable di `AI_JOBS`/`AGENT_JOBS`; KV `ORCH_RUNS`/`ORCH_LEADER`. Tidak boleh publish
  `jobs.*.completed` / DLQ.
- Alert "run macet" di Supervisor menyusul lewat event; tidak di v1.

## 5. Langkah (satu PR per langkah)

| # | Repo | Isi | Selesai bila |
|---|---|---|---|
| 0 | GitHub | **Buat repo** (izin user: nama, publik/privat), CI dasar (ruff + pytest + build image), README | repo ada, CI hijau |
| 1 | orchestrator | ADR 0001 orchestrator + **tabel transisi** + model pipeline/run + validasi `PIPELINES_FILE` | tes tabel transisi hijau |
| 2 | orchestrator | run store (KV CAS) + engine (outbox, pemindai, timeout, retry, cancel, gerbang) dengan fake NATS/KV | tes: restart di tengah run, hasil ganda/basi, timeout→cancel→retry |
| 3 | orchestrator | adapter ai-queue-worker + agent-runner, durable hasil | tes unit adapter |
| 4 | orchestrator | API HTTP + `__main__` + metrics + deploy compose | tes HTTP (401/400/idempoten `run_id`) |
| 5 | ai-queue-worker | user NATS `aiq-orchestrator` + ACL + E2E tolak subject terlarang | CI hijau |
| 6 | orchestrator | **E2E kontrak**: nats-server + image ai-queue-worker dipin + fake llama + stub agent-runner, pipeline contoh selesai | CI hijau |
| 7 | homelab | rollout: stack Portainer, mode bayangan di `agent:test` dulu, Gatus heartbeat | 1 run nyata sukses, 0 violation |

Langkah 1–4 bisa dikerjakan tanpa homelab. Langkah 5 dan 6 butuh langkah 3. Rollout (7) butuh izin.

## 6. Risiko / yang belum terbukti
- **Kriteria masuk V5 lama belum terpenuhi** (agent dispatch n8n idle sejak 2026-12-03, sukses 249/249). User
  memutuskan mulai merancang; mulai implementasi tetap butuh OK terpisah.
- Kontrak JSON antar-repo bisa bergeser → dijaga tes kontrak (langkah 6) dengan image ai-queue-worker dipin;
  naik versi pin = PR sendiri.
- Hermes kanban / openbot / OpenClaw belum dipelajari: adapter-nya tidak dirancang sekarang.

## Log perubahan
- 2026-12-10: **parkir dibuka** — user memilih software factory CoffeTip sebagai alur nyata pertama, D1 (gateway
  HTTP), D12 (approve lewat Telegram via n8n). Langkah 1 = ADR 0001 + model + validasi pipeline + `decide()`.
- 2026-12-10: **diparkir** setelah PR #1 (kerangka) merge. Alasan: agent dispatch n8n idle sejak 2026-12-03,
  pabrik CoffeTip sudah jalan di n8n; tanpa alur nyata, langkah 1–7 berisiko jadi kode tanpa pemakai.
- 2026-12-10: r1, dari desain ALC Langkah 11 + keputusan user (service & repo terpisah, n8n tetap, pola teruji).
