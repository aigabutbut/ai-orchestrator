# Keandalan & keamanan — ai-orchestrator V1

Status/event/error: [STATE_MACHINE.md](STATE_MACHINE.md). Endpoint/field: [CONTRACTS.md](CONTRACTS.md).
Kolom "Tes" merujuk ke [ACCEPTANCE_TESTS.md](ACCEPTANCE_TESTS.md) §3 (ID `FS-nn` = skenario nomor nn).

## 1. Matriks kegagalan

"Pesan" di V1 = request HTTP ke gateway pelaksana (orkestrator tidak publish/consume pesan pelaksana, TECHNICAL_DESIGN §3).

| # | Skenario | State awal | Titik gagal | Perilaku yang diharapkan | State tersimpan | Pesan/request | Pemulihan | Lulus bila |
|---|---|---|---|---|---|---|---|---|
| 1 | Crash sebelum dispatch | run baru `running/dispatching`, belum ada POST | proses mati setelah create | putaran berikut mengirim POST | tetap `dispatching` | 1 POST setelah restart | otomatis | child diterima tepat 1×, fase `waiting` |
| 2 | Crash setelah CAS, sebelum publish | `dispatching` attempt `a` (child_id tercatat) | mati sebelum POST | sama dengan #1 (CAS = langkah 1 outbox) | `dispatching` | POST child_id sama | otomatis | sama dengan #1 |
| 3 | Crash setelah publish, sebelum `dispatched=true` | POST sukses, CAS `waiting` belum | mati di antara keduanya | POST ulang child_id sama → gateway menjawab dari KV pelaksana (tanpa job kedua); CAS `waiting` | `waiting` | POST ulang (idempoten) | otomatis | pelaksana memproses 1× (hitung panggilan fake LLM = 1) |
| 4 | Child terkirim ganda | child diterima | POST ulang / redelivery NATS | worker/runner melihat KV (`processing` lease hidup → nak; `completed` → replay hasil, tanpa inference) | tidak berubah | ≥ 2 POST, 1 eksekusi | — | 1 eksekusi; dedup tidak bergantung jendela 120 dtk |
| 5 | Hasil ganda | `waiting`, child `completed` | GET membaca `completed` 2× (mis. crash setelah CAS) | bacaan kedua: run sudah di langkah berikut, child_id lama basi → diabaikan | langkah berikut | — | — | output langkah ditulis 1×, history 1 baris `child_succeeded` |
| 6 | Hasil basi | attempt `a+1` aktif | hasil attempt `a` muncul | diabaikan (child_id ≠ current) | tidak berubah | — | — | tidak ada tulis; tes `decide` baris "event basi" |
| 7 | Crash setelah CAS hasil, sebelum "ACK" | `waiting` → CAS langkah berikut sukses | mati sebelum aksi lanjutan | tidak ada ACK di V1; putaran berikut melanjutkan dari fase baru (mis. `dispatching` langkah berikut) | langkah berikut | POST langkah berikut setelah restart | otomatis | tidak ada langkah terlewat/dobel |
| 8 | Timeout, cancel sukses | `waiting`, lewat deadline | — | `stopping` → DELETE → GET `cancelled` → `backoff` (sisa retry) atau `failed step_timeout` | sesuai | DELETE (idempoten, diulang tiap pindai sampai terminal) | otomatis | attempt baru dimulai **setelah** `cancelled` terlihat |
| 9 | Timeout, cancel hilang | `stopping` | sinyal `ai.control.cancel` hilang / gateway DELETE 503 | `cancel_requested` sudah di KV pelaksana (dicatat gateway sebelum sinyal) → worker berhenti saat renew; DELETE diulang. Grace lewat tanpa terminal → `needs_attention cancel_unconfirmed` | `stopping` lalu `needs_attention` | DELETE berulang | operator cek pelaksana, lalu cancel run | tidak pernah retry tanpa konfirmasi |
| 10 | Attempt lama masih jalan saat retry | `stopping` | worker belum berhenti | tidak ada dispatch attempt baru selama `stopping` | `stopping` | tidak ada POST attempt baru | menunggu / `needs_attention` | invarian STATE_MACHINE §2 dites; E2E: fake LLM lambat, POST attempt 2 hanya setelah `cancelled` |
| 11 | NATS mati | run di fase apa pun | KV tak terjangkau | engine berhenti menulis; API 503 `store_unavailable`; gateway pelaksana juga 503 → transient | tidak berubah | tidak ada | otomatis setelah NATS kembali; deadline yang lewat diproses (→ `stopping`) | tidak ada run rusak; tidak ada keputusan tanpa CAS |
| 12 | Lease leader kedaluwarsa | leader A memegang lease | A macet > TTL lease | standby B mengambil alih (`acquire(settle)`), melanjutkan dari KV | tidak berubah | — | otomatis | run lanjut; tidak ada attempt dobel |
| 13 | Leader basi menulis | A kehilangan lease, B aktif | A masih menjalankan putaran | (a) A cek `lease.lost`/renew sebelum tiap putaran → berhenti; (b) tulis A yang lolos tetap CAS per run → kalah bila B sudah menulis; (c) bila A menang, transisinya sah karena `decide` deterministik dan dispatch idempoten (child_id sama) | konsisten | POST ganda child_id sama (tidak berbahaya) | otomatis | uji dua engine bersamaan pada fake KV: tiap attempt ≤ 1 child, transisi valid |
| 14 | Restart saat menunggu approval | `awaiting_approval` | proses restart | tidak ada yang berubah; approve setelah restart berjalan | `awaiting_approval` | — | — | approve sukses setelah restart |
| 15 | Pipeline berubah saat run aktif | run dengan hash H1 | file diubah → H2, restart | run lama tetap memakai snapshot H1; run baru H2; pipeline dihapus pun run lama tetap jalan | snapshot tidak berubah | — | — | langkah run lama sesuai snapshot H1 |
| 16 | Submit run ganda | — | n8n mengirim ulang | `run_id` + fingerprint sama → 200 run yang ada; beda → 409; bersamaan → KV `create` hanya satu yang menang | 1 run | — | — | tepat 1 record, respons sesuai |
| 17 | Referensi hasil tidak valid/kedaluwarsa | langkah `i+1` butuh output besar langkah `i` | gateway GET `unknown`/`result` null/sha256 beda | `failed input_unavailable` (bukan retry, bukan tebak) | `failed` | — | operator membuat run baru | error code benar; tidak ada child langkah `i+1` |
| 18 | Data sensitif ke pelaksana tak berwenang | pipeline/run salah konfigurasi | kind cloud / `data_class` turun | (a) validasi pipeline menolak kind cloud; (b) gateway menolak 403 (klien `orchestrator` hanya kind lokal; job sensitif ke cloud ditolak worker juga) → `failed executor_rejected`; (c) API menolak ubah `data_class` | `failed` | 1 POST ditolak 403 | perbaiki config | 0 job sensitif di subject `jobs.ai.cloud.>` (E2E memeriksa stream) |

## 2. Idempotensi dan outbox

- **Outbox (microservices.io "Transactional outbox"):** "tulis state" = CAS KV dengan `phase=dispatching` +
  `child_id`; "relay" = pemindai yang mengirim POST untuk semua run di fase itu. Tidak ada tabel outbox terpisah:
  record run **adalah** outbox-nya.
- **Idempotent consumer (microservices.io):** pelaksana mendedup per `job_id` di KV `AI_JOB_STATE` (TTL 7 hari) /
  `AGENT_JOB_STATE` (TTL 30 hari). `Nats-Msg-Id` (jendela 120 dtk) hanya optimasi di gateway; **tidak**
  diandalkan.
- **Batas idempotensi:** POST ulang aman selama KV pelaksana masih menyimpan child. Karena itu fase `dispatching`
  dibatasi `DISPATCH_GIVEUP_S` = 24 jam (jauh < 7 hari) → `needs_attention dispatch_stuck`, bukan POST ulang
  tanpa batas.
- **Pembuatan run:** idempotency key `run_id` + fingerprint (CONTRACTS §2).
- **Aksi API:** cancel/approve/reject idempoten lewat tabel transisi (ulang → respons sama, tanpa tulis).

## 3. Leader dan fencing

- `KvLease` disalin dari `ai-queue-worker/src/ai_common/lease.py` @ `ac716d9` (116 baris; header file salinan
  mencatat sumber + commit; pola k8s Lease + etcd lock). Bucket `ORCH_LEADER`, key `leader`, TTL lease = 3 ×
  interval renew (renew tiap 5 dtk, TTL 15 dtk — sama dengan Supervisor).
- Acquire: `acquire(settle=TTL)`; renew tiap putaran sebelum menulis; renew gagal → `lost=True` → engine berhenti
  sampai acquire ulang. Release saat shutdown.
- **Fencing:** helper tidak punya token untuk tulis di luar key lease. Keamanan tidak bergantung padanya:
  1. setiap tulis run CAS (`last=rev`);
  2. `decide` deterministik terhadap (state, observasi);
  3. aksi idempoten (child_id deterministik, DELETE idempoten);
  4. invarian "attempt baru hanya setelah child lama terminal" dicek dari state, bukan dari memori leader.
  Dua leader bersamaan paling buruk mengirim POST/DELETE ganda dengan id yang sama.
- Jam: lease memakai jam dinding (keterbatasan tercatat di helper). Deadline langkah juga jam dinding; selisih jam
  antar-replika hanya memajukan/memundurkan timeout beberapa detik.

## 4. Klasifikasi data, ACL, threat

### 4.1 Klasifikasi data (MUST)
- `data_class` run: default `sensitive`, ditetapkan saat create, tidak bisa diubah (tidak ada endpoint ubah).
  Diteruskan ke setiap job AI. Tidak ada field `data_class` per langkah (tidak bisa diturunkan per langkah).
- V1 tidak memakai rute cloud: validasi pipeline menolak kind cloud (SHOULD via `/v1/routes`), dan klien gateway
  `orchestrator` hanya `kinds: ["*"]` = lokal (pertahanan berlapis yang ditegakkan pelaksana, bukan orkestrator).
- agent-runner tidak punya `data_class`; ia lokal (VM 101 sandbox) dan hanya repo di `REPOS`.

### 4.2 ACL
- NATS: CONTRACTS §7 (hanya KV `ORCH_*`; deny `jobs.>`, `ai.>`, KV pelaksana).
- HTTP masuk: scope per klien (CONTRACTS §2). Cancel boleh oleh klien `runs:write` mana pun (homelab satu
  pemilik; LATER: pemilik run).
- HTTP keluar: key gateway AI khusus klien `orchestrator`; agent-runner key bersama (Q6).

### 4.3 Threat (ringkas)

| Ancaman | Dampak | Kendali |
|---|---|---|
| Key n8n bocor | buat/cancel run | scope tanpa approve; rotasi = ganti hash di config |
| Persetujuan palsu | lanjut tanpa review | scope `runs:approve` hanya pemilik; audit `decision.by` |
| Prompt injection dari output langkah ke langkah berikut | patch berbahaya ke agent-runner | agent-runner sandbox (container sekali pakai, repo allowlist); orkestrator tidak pernah merge/push/deploy |
| Output berisi secret masuk KV | bocor lewat `GET /v1/runs` | KV/API hanya LAN + Bearer; tidak lebih terbuka dari `AI_JOB_STATE` |
| Run dibanjiri | antrean GPU penuh | N5 batas run aktif (`MAX_ACTIVE_RUNS` 50 → 429) — SHOULD |
| Leader ganda | kerja ganda | §3 |
| Referensi output dipalsukan | input salah | ref hanya `child_id` milik run itu, isi diverifikasi sha256 dari record |

### 4.4 Redaksi
Log: tanpa header Authorization, tanpa isi `input.text`/output (hanya ukuran + sha256). Respons error tidak
menyertakan isi config.

### 4.5 Referensi hasil/artefak
Pemilik isi = pelaksana; orkestrator hanya menyimpan `{target, child_id, size, sha256}`. Akses lewat gateway
dengan key orkestrator. Retensi mengikuti pelaksana (KV 7/30 hari, stream `AI_JOBS` sesuai limit). Hilang/rusak
→ `input_unavailable`. Output tidak dikirim lewat NATS oleh orkestrator.

## 5. Observabilitas

Metrik (port `METRICS_PORT`):

| Metrik | Tipe | Label |
|---|---|---|
| `orch_runs` | gauge | `status` (aktif per status, termasuk `needs_attention`) |
| `orch_pending_dispatch` | gauge | — (run di fase `dispatching`) |
| `orch_pending_dispatch_age_seconds` | gauge | — (tertua) |
| `orch_run_duration_seconds` | histogram | `pipeline`, `status` akhir |
| `orch_runs_finished_total` | counter | `pipeline`, `status`, `error_code` |
| `orch_step_retries_total` | counter | `pipeline`, `step` |
| `orch_step_timeouts_total` | counter | `pipeline`, `step` |
| `orch_cancel_pending_age_seconds` | gauge | — (tertua di `stopping`/`cancelling`) |
| `orch_approval_wait_seconds` | gauge | — (tertua di `awaiting_approval`) |
| `orch_executor_errors_total` | counter | `target`, `kind` (`transient`/`rejected`) |
| `orch_cas_conflicts_total` | counter | — |
| `orch_leader` | gauge | — (1 = leader) |

"Run macet" = `needs_attention` > 0 atau `pending_dispatch_age` > 600 dtk atau `cancel_pending_age` >
`CANCEL_GRACE_S`. Log: JSON satu baris, field `run_id`, `child_id`, `event`, `from`, `to`.

## 6. Strategi pemulihan operator

| Status | Tindakan |
|---|---|
| `needs_attention child_lost` / `cancel_unconfirmed` | cek child di gateway pelaksana (`GET /v1/jobs|runs/{child_id}`) / Supervisor; pastikan berhenti; lalu `POST /v1/runs/{id}/cancel`; buat run baru bila perlu |
| `needs_attention dispatch_stuck` | cek gateway pelaksana hidup; cancel run; buat run baru |
| NATS/KV hilang total | restore vzdump VM 100; run setelah titik backup hilang → n8n mengirim ulang dengan `run_id` sama |
