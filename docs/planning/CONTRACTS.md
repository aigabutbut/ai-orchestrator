# Kontrak — ai-orchestrator V1

Kanonik untuk API, schema pipeline, model run, kontrak child, adapter, dan izin NATS. Nama status/fase/error run:
[STATE_MACHINE.md](STATE_MACHINE.md). Field pelaksana dikutip dari ai-queue-worker `main` @ `ac716d9`
(`src/ai_worker/models.py`, `src/ai_worker/gateway.py`, `src/agent_runner/models.py`, `src/agent_runner/gateway.py`).

## 1. Pola nama

| Nama | Pola | Catatan |
|---|---|---|
| `run_id` | `^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$` | dari klien (disarankan: id eksekusi n8n) atau UUID hex dari server |
| nama pipeline / langkah | `^[a-z][a-z0-9-]{0,31}$` | |
| `child_id` | `o-<run_id>-<step_index>-<attempt>`; putaran perbaikan n: `…-t<n>-<attempt>` (technician) / `…-q<n>-<attempt>` (agent ulang) | maks 92 karakter; lolos `JOB_ID_PATTERN` pelaksana `^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$` |

`child_id` **deterministik**: kiriman ulang untuk attempt yang sama selalu memakai id yang sama (idempotent consumer).

## 2. HTTP API

Auth: `Authorization: Bearer <key>` (RFC 6750), dibandingkan `hmac.compare_digest` dengan hash di
`ORCH_CLIENTS_JSON` — pola yang sama dengan `GATEWAY_CLIENTS_JSON` ai-queue-worker (yang disimpan hanya sha256):

```json
{"n8n": {"key_sha256": "<hex>", "scopes": ["runs:write"]},
 "n8n-approve": {"key_sha256": "<hex>", "scopes": ["runs:approve"]},
 "owner": {"key_sha256": "<hex>", "scopes": ["runs:write", "runs:approve"]}}
```

Scope: `runs:read` = list, get (dasbor, tanpa aksi tulis). `runs:write` = create, list, get, cancel. `runs:approve` = approve, reject, list, get. Service **menolak start** bila
tabel klien kosong (ADR 0001 ai-queue-worker §6). Setiap aksi tulis dicatat di log audit (`client`, `action`,
`run_id`, `outcome`).

| Method & path | Scope | Body | Respons |
|---|---|---|---|
| `POST /v1/runs` | write | `{run_id?, pipeline, input, data_class?}` | 201 baru; 200 sudah ada & fingerprint sama; 409 `run_id_conflict`; 400 `invalid_request`; 404 `pipeline_not_found`; 503 `store_unavailable` |
| `GET /v1/runs?limit=&status=` | read/write/approve | — | 200 `{runs:[ringkasan], total}`; terbaru dulu, `limit` 1–100 (bawaan 20); ringkasan tanpa output/riwayat, `input_preview` ≤120 huruf, `steps:[{name, state: done\|active\|pending\|failed\|attention, repair?}]`; 400 `invalid_request` |
| `GET /v1/runs/{id}` | read/write/approve | — | 200 run view (§3); 404 `not_found` |
| `POST /v1/runs/{id}/cancel` | write | `{reason?}` | 202 `cancelling`; 200 sudah/langsung `cancelled`; 409 `invalid_transition` (sudah succeeded/failed) |
| `POST /v1/runs/{id}/approve` | approve | `{comment?}` | 200; 409 `invalid_transition` |
| `POST /v1/runs/{id}/reject` | approve | `{comment?}` | 200; 409 `invalid_transition` |
| `GET /healthz` | tanpa auth | — | 200/503 `{status, store, leader, counts:{running, awaiting_approval, cancelling, needs_attention}}` |

Error API (kanonik): `unauthorized` (401), `forbidden` (403, scope kurang), `invalid_request` (400),
`pipeline_not_found` (404), `not_found` (404), `run_id_conflict` (409), `invalid_transition` (409),
`too_many_runs` (429, run aktif ≥ `MAX_ACTIVE_RUNS`, SHOULD), `store_unavailable` (503 + `Retry-After: 5`). Body error: `{"error": "<code>", "detail": "<teks>"}`.

**Idempotensi create (MUST):** `fingerprint = sha256(canonical_json({pipeline, pipeline_hash, input,
data_class_efektif}))`. `run_id` sudah ada + fingerprint sama → 200 dengan run yang ada (tanpa tulis). Fingerprint
beda → 409 `run_id_conflict`. Create memakai KV `create` (gagal bila key ada) sehingga dua request bersamaan
menghasilkan satu run. Tanpa `run_id` → server membuat UUID (tidak idempoten; n8n SHOULD selalu mengirim `run_id`).

Body `input` (extra=forbid): `{"text": str (1..65536 karakter), "repo"?: "<owner>/<name>", "ref"?: str}`.
`repo` wajib bila pipeline punya langkah `agent`. Pola `repo`/`ref` = `REPO_PATTERN`/`REF_PATTERN` agent-runner.

`data_class`: `"sensitive"` (default bila kosong) | `"normal"`. Tidak bisa diubah setelah run dibuat.

## 3. Model run (nilai KV `ORCH_RUNS`, key = `run_id`)

```json
{
  "schema_version": 1,
  "run_id": "n8n-12345",
  "fingerprint": "<sha256>",
  "pipeline": {"name": "coffeetip-factory", "hash": "<sha256 canonical>", "schema_version": 1,
               "steps": [ /* snapshot persis definisi langkah saat create */ ]},
  "input": {"text": "...", "repo": "aigabutbut/coffeetip", "ref": "main"},
  "data_class": "sensitive",
  "status": "running",
  "step_index": 1,
  "current": {"attempt": 1, "child_id": "o-n8n-12345-1-1", "phase": "waiting",
              "accepted_at": 1765400000.0, "deadline": 1765400900.0, "not_before": null, "cancel_deadline": null,
              "dispatch_first_at": 1765399999.0, "last_error": null},
  "outputs": {"architect": {"text": "...", "ref": null, "size": 812, "sha256": "<hex>"}},
  "decision": null,
  "error": null,
  "history": [{"at": "...", "event": "dispatch_accepted", "from": "running/dispatching", "to": "running/waiting",
               "child_id": "o-n8n-12345-1-1", "by": null, "detail": null}],
  "created_at": "...", "updated_at": "...", "finished_at": null
}
```

- Semua waktu = epoch detik (float), seperti `lease_until` ai-queue-worker.
- `history` = jejak audit **durable** (ikut CAS bersama state), dibatasi 200 baris terakhir; baris `create`,
  `approve`/`reject`, `cancel_request` dan transisi ke terminal **tidak pernah** dipangkas.
- `outputs[step].text` diisi bila ≤ `INLINE_OUTPUT_MAX` (32 KB). Lebih besar → `text: null`,
  `ref: {"target": "ai"|"agent", "child_id": "..."}`; isi diambil ulang lewat gateway saat dibutuhkan dan
  diverifikasi `sha256`.
- Ukuran record dijaga ≤ 256 KB (batas payload NATS default 1 MB).
- Run view API = record ini tanpa field internal `fingerprint`.

## 4. Schema pipeline (`PIPELINES_FILE`)

```text
Contoh lengkap (factory CoffeTip, 5 langkah): examples/pipelines.json
```

Validasi (pydantic, `extra="forbid"` di semua level; gagal = service tidak start):

| Field | Aturan |
|---|---|
| `schema_version` | `1` |
| `steps` | 1..10 langkah, nama unik, minimal satu langkah non-gate |
| `target: "ai"` | `kind` (pola kind ai-queue-worker `^[a-z][a-z0-9-]{1,31}$`; rute cloud ditolak lewat `/v1/routes` di langkah 4 dan klien gateway), `system_prompt?` (≤ 16 KB), `input_from` = daftar 1..10 berisi `"run"` (default `["run"]`) atau nama langkah otomatis (`ai`/`agent`) **sebelumnya**, `params?` ⊆ {`temperature`, `top_p`, `max_tokens`}, `fallback_kind?` (rute cloud; butuh `retries ≥ 1`, beda dari `kind`; hanya berlaku di run `data_class: normal`, lihat di bawah) |
| `target: "agent"` | `task` ∈ {`check`, `test`, `audit`}, `patch_from?` = langkah `ai` atau technician sebelumnya, `repair?` (di bawah) |
| `repair` | `{name, kind, system_prompt?, params?, timeout_s, retries (0..2), max_rounds (1..3), fallback_kind?}`; butuh `patch_from`; `name` unik di pipeline dan bisa dirujuk langkah sesudahnya (= diff terakhir, fallback ke `patch_from` langkah agent) |
| `gate: "human"` | tanpa field lain |
| `timeout_s` | 10..86400, wajib untuk langkah otomatis |
| `retries` | 0..2, default 0 |
| anggaran | rumus STATE_MACHINE §7 ≤ `MAX_RUN_BUDGET_S` |
| `kind` (SHOULD) | ada di `GET /v1/routes` gateway dan `provider` = `local`; gateway tak terjangkau saat start → log peringatan, tidak gagal |

`pipeline_hash = sha256(json.dumps(definisi_pipeline, sort_keys=True, separators=(",", ":")))`.
Run menyimpan snapshot `steps` + hash; engine **hanya** membaca snapshot. Mengubah/menghapus pipeline di file tidak
memengaruhi run yang sudah dibuat; run baru memakai definisi baru (hash baru).

## 5. Kontrak child (orkestrator → gateway pelaksana)

### 5.1 Langkah `ai` → gateway ai-queue-worker (`AI_GATEWAY_URL` = gateway heavy `http://192.168.18.175:8091`)

Gateway heavy dipakai karena `LLM_MAX_TOKENS_CAP` = 16384 (stack 2, dicek 2026-12-10); gateway :8088 memakai
default 4096 sehingga `max_tokens` 16000 builder/technician ditolak 400 → `failed executor_rejected`. Semua kind
(`analysis`, `heavy`, dst.) bisa dikirim lewat gateway mana pun karena `ROUTES_JSON` sama.

`POST /v1/jobs` (body = `JobRequest` schema 3):

```json
{"schema_version": 3, "job_id": "<child_id>", "kind": "<step.kind>",
 "system_prompt": "<step.system_prompt>", "prompt": "<gabungan input_from, lihat di bawah>",
 "params": {...}, "data_class": "<run.data_class>",
 "metadata": {"orchestrator_run": "<run_id>", "step": "<name>", "attempt": 1}}
```

- `prompt` = setiap sumber `input_from` berurutan sebagai blok `## <sumber>\n<teks>` dipisah baris kosong
  (`"run"` → `## input` berisi `input.text`; langkah agent → teks JSON `{passed, summary, commit}`).
- **Fallback cloud** (Q5): bila langkah punya `fallback_kind` dan run `data_class: normal`, attempt 1 dikirim ke
  `kind` lokal + `"routing": {"escalate_on_fail": true}` (worker mengoper jawaban terpotong ke rute cloud dalam job
  yang sama); attempt ≥ 2 (retry setelah gagal/timeout) dikirim ke `fallback_kind` tanpa `routing`, dengan
  `metadata.fallback_from = <kind>`. Run `sensitive` mengabaikan `fallback_kind`.
- Technician (child role `repair`) memakai kontrak yang sama dengan `kind`/`system_prompt`/`params` dari blok
  `repair`; `prompt` = `## input` (input.text) + `## diff` (diff terakhir: technician sebelumnya atau `patch_from`)
  + `## hasil <langkah agent>` (`outputs[<langkah agent>]` = ringkasan tes merah, disimpan R31).
- Klien gateway khusus `orchestrator` di `GATEWAY_CLIENTS_JSON` dengan `kinds: ["*"]` (**lokal saja**) → kind cloud
  ditolak 403 oleh gateway walau pipeline salah (pertahanan kedua). `source_client` ditimpa gateway.
- `routing` (eskalasi cloud) **tidak** dikirim di V1.
- Respons yang dipakai: 200/202 → `dispatch_accepted`; 400/401/403/404 → `dispatch_rejected`; 503/timeout/jaringan →
  `dispatch_transient`. POST ulang id yang sama: gateway menjawab dari KV `AI_JOB_STATE` (publish ulang hanya bila
  masih `queued`; worker idempoten per `job_id`).
- Status: `GET /v1/jobs/{child_id}` → `{job_id, status, attempts, error, result, result_ref?, cancel_requested?}`.
  `status` ∈ `queued|processing|retry_wait|completed|failed|cancelled|unknown`. Output = `result.output`
  (teks). Hasil besar dibaca gateway dari stream `AI_JOBS` lewat `result_ref` (sha256 diverifikasi gateway).
- Cancel: `DELETE /v1/jobs/{child_id}?reason=...` (butuh `CANCEL_ENABLED=true`, aktif di semua stack sejak v3.8.0).

### 5.2 Langkah `agent` → gateway agent-runner (`AGENT_GATEWAY_URL`, mis. `http://192.168.18.176:8089`)

`POST /v1/runs` (body = `RunJob` schema 1):

```json
{"schema_version": 1, "job_id": "<child_id>", "repo": "<input.repo>", "ref": "<input.ref|main>",
 "task": "<step.task>", "patch": "<diff terakhir: outputs[technician] bila putaran > 0, selain itu outputs[patch_from]>|null",
 "metadata": {"orchestrator_run": "<run_id>", "step": "<name>", "attempt": 1}}
```

- Auth: satu `GATEWAY_API_KEY` bersama (gateway agent-runner belum punya tabel klien; OPEN_QUESTIONS Q6).
- 400 = repo tidak di `REPOS` / job tidak valid → `dispatch_rejected`.
- Status: `GET /v1/runs/{child_id}`; `status` ∈ `queued|running|retry_wait|completed|failed|cancelled|unknown`.
  `completed` + `result.passed=true` → `child_succeeded` (output = `{passed, summary, commit}` sebagai teks JSON);
  `passed=false` → `child_checks_failed`.
- Cancel: `DELETE /v1/runs/{child_id}?reason=...`.

## 6. Kontrak adapter (internal)

```text
dispatch(child: ChildSpec) -> Accepted(status) | Rejected(error) | Transient(error)
status(child_id) -> Succeeded(output) | ChecksFailed(summary) | Failed(error) | Cancelled
                    | Pending | Missing | Transient(error)
cancel(child_id, reason) -> Cancelled | Cancelling | AlreadyTerminal | Transient(error)
fetch_output(ref) -> text | Missing | Transient(error)
```

| Sifat | ai-queue-worker | agent-runner |
|---|---|---|
| Jaminan kirim | at-least-once dari orkestrator; idempoten di pelaksana per `job_id` selama KV `AI_JOB_STATE` hidup (TTL 7 hari) | sama, KV `AGENT_JOB_STATE` (TTL 30 hari) |
| Dedup `Nats-Msg-Id` (120 dtk) | hanya optimasi di dalam gateway; **bukan** dasar idempotensi | sama |
| Cancel | KV dulu (`cancel_requested`), sinyal `ai.control.cancel` best-effort; konfirmasi = `cancelled` di KV | sama; berhenti fisik = `docker rm -f` |
| Hasil `cancelled` | **tidak** terbit di `jobs.ai.completed` maupun DLQ (hanya KV + event best-effort) | sama |
| Retry internal | ya (HTTP per delivery + `MAX_PROCESSING_ATTEMPTS`) | ya (`MAX_ATTEMPTS`) |

Adapter tidak me-retry sendiri; semua retry diputuskan engine (Transient → backoff kirim, child_id sama).

Pemetaan HTTP (langkah 3, `adapters.py`; bentuk respons `job_view`/`run_view` @ eedd8aa):

| Operasi | Respons → hasil |
|---|---|
| dispatch | 200/202 → `Accepted`; 4xx selain 408/429 → `Rejected` (body/kebijakan/key salah, deterministik); 408/429/5xx/jaringan → `Transient` |
| status | 404 / `unknown` → `Missing`; `queued`/`processing`/`running`/`retry_wait` → `Pending`; `completed` → `Succeeded` (AI: `result.output`; agent `passed=true`: JSON `{passed, summary, commit}`) / `ChecksFailed(summary)` (agent `passed=false`); `completed` tanpa `result` (ref hilang) → `Failed`; `failed` → `Failed(error)`; `cancelled` → `Cancelled`; kode lain / status tak dikenal → `Transient` + log |
| cancel | 200 → `Cancelled`; 202 → `Cancelling`; 409 → `AlreadyTerminal`; lainnya (termasuk 403 `cancel_disabled`) → `Transient` + log |
| fetch_output | `Succeeded` → teks; `Transient` → `Transient`; lainnya → `Missing` (engine memverifikasi sha256) |

## 7. NATS: subject, bucket, izin

Orkestrator V1 **tidak** publish/subscribe subject pelaksana. Yang dipakai hanya KV milik sendiri:

| Bucket | Isi | Retensi |
|---|---|---|
| `ORCH_RUNS` | record run (§3), `history=1` | **tanpa TTL bucket**; run terminal dihapus pemindai setelah `RETENTION_DAYS` (default 30) |
| `ORCH_LEADER` | lease leader (`KvLease`) | TTL bucket = 3 × interval renew (seperti `AI_SUPERVISOR`) |

User NATS `aiq-orchestrator` (ditambahkan lewat PR ai-queue-worker `docker-compose.nats.yml`, IMPLEMENTATION_PLAN §5):

```text
publish allow: $JS.API.STREAM.INFO.KV_ORCH_RUNS, $JS.API.STREAM.INFO.KV_ORCH_LEADER,
               $JS.API.DIRECT.GET.KV_ORCH_RUNS.>, $JS.API.DIRECT.GET.KV_ORCH_LEADER.>,
               $JS.API.STREAM.MSG.GET.KV_ORCH_RUNS, $JS.API.STREAM.MSG.GET.KV_ORCH_LEADER,
               $JS.API.CONSUMER.*.KV_ORCH_RUNS.>,           # daftar key untuk pemindai
               $KV.ORCH_RUNS.>, $KV.ORCH_LEADER.>
publish deny:  jobs.>, ai.>, $KV.AI_JOB_STATE.>, $KV.AGENT_JOB_STATE.>
subscribe allow: _INBOX.>
```

Bucket dibuat admin (`aiq-admin`, skrip) — pola D11 ADR 0001 ai-queue-worker; orkestrator tidak membuat bucket.

## 8. Versi

- `schema_version` terpisah untuk: pipeline file (1), record run (1). Pembaca menolak versi yang lebih baru
  dengan error jelas (record run: dibiarkan, tidak disentuh — pola `status_known` ai-queue-worker).
- Kontrak child dipin ke versi gateway: E2E memakai image `ghcr.io/aigabutbut/ai-queue-worker:sha-ac716d9` dan
  `ghcr.io/aigabutbut/agent-runner:<tag dipilih di langkah 6>` (yang LIVE di VM 101: `sha-0bcb3ef`; apakah tag
  `sha-ac716d9` juga terbit untuk agent-runner belum diverifikasi, OPEN_QUESTIONS Q8); menaikkan pin = PR sendiri
  dengan E2E hijau.
- API HTTP: prefix `/v1`; field baru hanya tambahan opsional.
