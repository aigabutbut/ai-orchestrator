# Desain teknis — ai-orchestrator V1

Kanonik: status/event di [STATE_MACHINE.md](STATE_MACHINE.md), field/endpoint di [CONTRACTS.md](CONTRACTS.md).
Bukti kode: ai-queue-worker `main` @ `ac716d9`.

## 1. Komponen

```text
n8n ──HTTP Bearer──▶ ai-orchestrator (1 container, VM 100)
                      ├─ api       : POST/GET /v1/runs…, /healthz          (semua replika)
                      ├─ engine    : pemindai + decide() + aksi           (leader saja)
                      ├─ store     : KV ORCH_RUNS (CAS)                   ─▶ NATS JetStream (stack 1)
                      ├─ lease     : KV ORCH_LEADER (KvLease, disalin)    ─▶ NATS JetStream
                      └─ adapters  : ai   ──HTTP──▶ gateway ai-queue-worker :8088 ─▶ NATS ─▶ worker
                                     agent──HTTP──▶ gateway agent-runner   :8089 ─▶ NATS ─▶ runner
```

Satu paket Python `ai_orchestrator`: `models.py`, `pipelines.py`, `machine.py` (decide murni), `store.py`,
`lease.py` (salinan), `engine.py`, `adapters.py`, `api.py`, `__main__.py`, `metrics.py`. Tidak ada lapisan lain.

## 2. Alur data

1. n8n `POST /v1/runs` → api validasi + fingerprint → `create` KV (`decide(None, create)` → `running/dispatching`).
2. Leader: pemindai tiap `SCAN_INTERVAL_S` (5 dtk) membaca semua key `ORCH_RUNS` non-terminal, untuk tiap run:
   observasi (dispatch / GET status / cancel sesuai fase) → event → `decide` → CAS → aksi.
3. Output langkah disimpan di record run (inline ≤ 32 KB, selebihnya referensi ke child).
4. Gerbang: run diam di `awaiting_approval`; pemilik `POST …/approve` → api CAS → leader melanjutkan.
5. n8n membaca hasil dengan `GET /v1/runs/{id}` (polling).

Pola: **rekonsiliasi level-based** (Kubernetes controller): setiap putaran membandingkan state tersimpan dengan
status pelaksana. Tidak ada konsumer pesan hasil, jadi tidak ada urutan ack yang bisa salah.
`shortcut: GET per child aktif tiap 5 dtk, cukup untuk ≤ 50 run aktif; bila lebih, pakai ?wait= long-poll atau
konsumer AI_EVENTS (LATER).`

## 3. Integrasi NATS

- Orkestrator memakai NATS **hanya** untuk state miliknya: KV `ORCH_RUNS` dan `ORCH_LEADER` (CONTRACTS §7).
- Semua interaksi dengan pelaksana lewat gateway HTTP mereka. Gateway yang menulis KV pelaksana, publish job,
  mengirim sinyal cancel, menegakkan kebijakan data, dan membaca `result_ref`. Orkestrator tidak perlu izin apa
  pun pada subject `jobs.*`, `ai.control.cancel`, atau KV `AI_JOB_STATE`/`AGENT_JOB_STATE`.
- Alasan (D1 §9): logika cancel (`request_cancel`, CAS + baca ulang maks 5× + tombstone) dan kebijakan data hanya
  ada di kode ai-queue-worker. Aturan "tanpa import" berarti integrasi NATS langsung harus **menulis ulang** logika
  itu terhadap KV milik repo lain — sumber drift yang paling berbahaya. Gateway sudah teruji di produksi (n8n
  memakainya).

## 4. Arsitektur adapter

Dua kelas kecil di `adapters.py` (`AiGateway`, `AgentGateway`) dengan kontrak CONTRACTS §6. Keduanya memetakan
kode HTTP + `status` ke hasil bertipe; tidak ada retry di adapter. Klien HTTP: `httpx` (timeout 10 dtk).
Key gateway dibaca dari file (`AI_GATEWAY_KEY_FILE`, `AGENT_GATEWAY_KEY_FILE`), tidak dari env berisi nilai.

## 5. Persistensi state

- **Sumber kebenaran tunggal:** KV `ORCH_RUNS`, satu key per run, setiap tulis CAS (`update(last=rev)`;
  create = `create`). Konflik CAS → baca ulang → `decide` lagi (maks 5×, pola `request_cancel`).
- **Durable:** record run termasuk `history` (audit transisi + keputusan approve/reject) dan `decision`.
- **Best-effort:** log terstruktur dan metrik. Tidak ada event NATS di V1.
- **Bukan event sourcing:** state = snapshot terakhir + history terbatas. Event sourcing penuh tidak dibutuhkan
  karena tidak ada replay/proyeksi yang membacanya (D3).
- **Retensi (D2):** bucket tanpa TTL. Pemindai menghapus run terminal yang `finished_at` lebih tua dari
  `RETENTION_DAYS` (30) dengan `delete(last=rev)`. Run aktif tidak pernah kedaluwarsa. Mengapa bukan TTL per key
  (NATS 2.12.7 mendukungnya lewat `allow_msg_ttl`): TTL ditetapkan saat tulis, jadi setiap transisi ke terminal
  harus menulis TTL yang benar dan run aktif harus selalu tanpa TTL — logika yang sama dengan sweep tetapi lebih
  sulit dites, dan butuh opsi stream yang tidak bisa dibatalkan.
- **Backup:** data JetStream ikut vzdump harian VM 100 (03:30 → NAS). Tidak ada backup tambahan di V1.

## 6. Mekanisme pemulihan

| Kejadian | Pemulihan |
|---|---|
| Proses mati / restart | leader baru (atau proses yang sama) mengambil lease, pemindai melanjutkan semua run non-terminal dari KV |
| Crash di tengah dispatch | fase `dispatching` → kirim ulang `child_id` sama (idempoten di gateway) |
| Crash setelah membaca hasil, sebelum CAS | putaran berikut membaca ulang status yang sama |
| Crash setelah CAS | putaran berikut melihat fase baru; tidak ada yang hilang |
| NATS putus | api 503 `store_unavailable`, engine berhenti menulis; lanjut saat tersambung |
| Gateway pelaksana putus | `dispatch_transient` / status `Transient`: tunggu; tenggat timeout tetap berjalan |

Rincian per skenario: [RELIABILITY_AND_SECURITY.md](RELIABILITY_AND_SECURITY.md) §1.

## 7. Model keamanan (ringkas; rinci di RELIABILITY_AND_SECURITY §3–4)

- API: Bearer per klien + scope (`runs:write`, `runs:approve`); n8n tidak diberi `runs:approve`.
- Pelaksana: klien gateway `orchestrator` hanya kind lokal → V1 tidak bisa mengirim ke cloud.
- `data_class` run default `sensitive`, diteruskan apa adanya ke job AI, tidak bisa diturunkan.
- NATS: user `aiq-orchestrator` hanya KV miliknya; deny eksplisit untuk `jobs.>` dan `ai.>`.
- Secret: key API hanya sebagai sha256 di config; key gateway dari file; header Authorization tidak pernah dilog.

## 8. Deployment

- Image `ghcr.io/aigabutbut/ai-orchestrator:sha-<commit>` (CI build + smoke test, pola ai-queue-worker).
- Stack Portainer baru di VM 100, network yang bisa menjangkau NATS stack 1 dan kedua gateway.
- 1 replika aktif. Replika standby (SHOULD): container kedua; aman karena kebenaran dari CAS per run, lease hanya
  mencegah kerja ganda.
- Env: `NATS_URL`, `NATS_USER=aiq-orchestrator`, `NATS_PASSWORD_FILE`, `PIPELINES_FILE`, `ORCH_CLIENTS_JSON`,
  `AI_GATEWAY_URL`, `AI_GATEWAY_KEY_FILE`, `AGENT_GATEWAY_URL`, `AGENT_GATEWAY_KEY_FILE`, `HTTP_PORT` (8093),
  `METRICS_PORT` (9121), `SCAN_INTERVAL_S`, `CANCEL_GRACE_S`, `RETRY_BASE_S`, `RETRY_MAX_S`, `DISPATCH_GIVEUP_S`,
  `MAX_RUN_BUDGET_S`, `RETENTION_DAYS`, `MAX_ACTIVE_RUNS` (50). (Port 8093/9121: usulan, belum dipakai menurut daftar layanan — dicek di
  langkah 7.)
- Health: `/healthz` = NATS tersambung + KV terbaca (readiness); proses hidup = liveness Docker.
- Graceful shutdown (SIGTERM): berhenti menerima tulis API, selesaikan putaran pemindai yang sedang jalan (maks
  10 dtk), lepas lease (`release`), tutup NATS. Tidak ada state di memori yang perlu disimpan.
- Sumber daya: ±64–128 MB RAM, CPU kecil; tanpa GPU.
- Alert: Gatus HTTP check ke `/healthz` dengan kondisi `[STATUS] == 200` dan `[BODY].counts.needs_attention == 0`
  → Telegram lewat konfigurasi Gatus yang ada. Metrik Prometheus untuk dashboard (RELIABILITY §5).

## 9. Deviasi dari blueprint r1

| ID | Usulan r1 | Masalah | Rekomendasi | Alasan teknis | Kompleksitas | Keandalan | Butuh OK pemilik |
|---|---|---|---|---|---|---|---|
| D1 (MUST) | Publish job anak ke subject NATS pelaksana + durable hasil `jobs.*.completed`/DLQ | (a) job `cancelled` tidak terbit di completed/DLQ → orkestrator tak pernah melihat konfirmasi cancel; (b) cancel harus menulis KV `AI_JOB_STATE` → menulis ulang `request_cancel` tanpa import; (c) kebijakan data & `source_client` dilewati; (d) butuh 2 durable + ACL luas | Pakai gateway HTTP pelaksana (POST/GET/DELETE) | gateway sudah idempoten, cancel terkonfirmasi, kebijakan data ditegakkan, dipakai n8n di produksi | turun banyak (tanpa konsumer, tanpa urutan ack, ACL kecil) | naik | **Ya** — brief menyebut "NATS-based integration" non-negotiable; NATS tetap dipakai untuk state |
| D2 (MUST) | KV `ORCH_RUNS` TTL 30 hari | TTL bucket menghapus run aktif / menunggu review > 30 hari | Tanpa TTL bucket + sweep run terminal > 30 hari | TTL KV per bucket berlaku untuk semua key | +1 aturan pemindai | naik | Ya (retensi data) |
| D3 (LATER) | Event `ai.events.run.<status>` di `AI_EVENTS` | belum ada pembaca; best-effort bukan riwayat durable | Tunda; audit di `history` record run | jangan bangun yang tidak dibaca | turun | sama | Tidak |
| D4 (MUST) | timeout → cancel → retry | child lama bisa tetap jalan saat attempt baru dimulai (cancel = sinyal) | `stopping` → tunggu terminal di KV pelaksana → baru `backoff`/retry; tak terkonfirmasi → `needs_attention` | tidak ada dua attempt aktif | +2 fase, +1 status | naik | Tidak |
| D5 (MUST) | contoh `retries: 1`, tanpa klasifikasi error | retry amplification di atas retry pelaksana; tes merah di-retry | default 0, maks 2; `checks_failed`/`executor_rejected` tak pernah retry | pelaksana sudah retry internal | kecil | naik | Tidak |
| D6 (MUST) | pipeline dimuat saat start | run lama berjalan dengan definisi baru setelah file berubah | snapshot `steps` + `pipeline_hash` di record run | run immutable | kecil | naik | Tidak |
| D7 (MUST) | `run_id` dari klien = idempotensi | request beda dengan `run_id` sama diam-diam dianggap sama | fingerprint; beda → 409 | idempotency key ala Stripe | kecil | naik | Tidak |
| D8 (MUST) | lease leader + fencing | `KvLease` tidak punya fencing token untuk tulis lain | lease = cegah kerja ganda; **kebenaran = CAS per run** + `child_id` deterministik + `decide` deterministik | pola optimistic concurrency k8s controller | turun (tanpa token) | sama/naik | Tidak |
| D9 (SHOULD) | status `created` | tidak ada jeda yang perlu status | run dibuat langsung `running/dispatching` | lebih sedikit transisi | turun | sama | Tidak |
| D10 (MUST) | `result_ref` disimpan, isi tidak | referensi pelaksana kedaluwarsa (KV 7 hari, stream terbatas) | output ≤ 32 KB inline; selebihnya ref + sha256; hilang → `input_unavailable` | sebagian besar output teks kecil | kecil | naik | Tidak |
| D11 (SHOULD) | tanpa run deadline | run bisa retry tanpa batas waktu | anggaran waktu divalidasi statis saat load pipeline | tanpa timer baru | kecil | naik | Tidak |
| D12 (MUST) | Bearer satu key | n8n bisa approve sendiri | scope `runs:write` / `runs:approve` | gerbang manusia bermakna | kecil | naik | Ya (siapa pemegang key approve) |
| D13 (MUST) | Langkah 0 "buat repo" | repo sudah ada (PR #1 merged) | langkah 0 = selesai | — | — | — | Tidak |
| D15 (MUST, keputusan pemilik) | linier tanpa loop | qa merah = run gagal; factory butuh perbaikan otomatis | blok `repair` (technician) di langkah agent, loop maks `max_rounds` | pola Step Functions Catch → perbaikan → kembali dengan penghitung | +2 baris tabel, +2 field `current` | naik (lebih banyak run selesai), dibatasi anggaran | Sudah (2026-12-10) |
| D14 (SHOULD) | Langkah 5: ACL publish subject rute, durable `AI_JOBS`/`AGENT_JOBS` | tidak dibutuhkan setelah D1 | Langkah 5: user NATS untuk KV sendiri + skrip buat bucket | izin minimum | turun | naik | Tidak |
