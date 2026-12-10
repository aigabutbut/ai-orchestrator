# State machine run — ai-orchestrator V1

Dokumen ini **kanonik** untuk nama status, fase, event, dan error code. Dokumen lain merujuk ke sini.
Implementasi: fungsi murni `decide(run, event, now, cfg) -> (run_baru | None, aksi[])` (IMPLEMENTATION_PLAN §1);
**setiap baris tabel §4 = satu tes**.

Rujukan pola: AWS Step Functions (Task + TimeoutSeconds + Retry + Catch, status eksekusi eksplisit), Temporal
(activity timeout → cancel → retry; hasil activity basi diabaikan), Kubernetes controller (rekonsiliasi level-based:
keputusan diambil dari state tersimpan + observasi terbaru, bukan dari urutan pesan).

## 1. Status run

| Status | Arti | Terminal |
|---|---|---|
| `running` | ada langkah otomatis aktif; detailnya di `current.phase` | tidak |
| `awaiting_approval` | berhenti di gerbang `human`, menunggu approve/reject | tidak |
| `cancelling` | cancel run sudah dicatat; menunggu child aktif terkonfirmasi berhenti | tidak |
| `needs_attention` | orkestrator **tidak bisa memutuskan dengan aman** (status child tidak pasti); hanya cancel operator | tidak |
| `succeeded` | semua langkah selesai | ya |
| `failed` | gagal dengan `error.code` | ya |
| `cancelled` | dibatalkan | ya |

Status r1 `created` dihapus: run dibuat langsung `running/dispatching` dalam satu tulis (tidak ada jeda yang perlu
diberi nama).

## 2. Fase langkah (hanya saat `running`)

| Fase | Arti | Child aktif? |
|---|---|---|
| `dispatching` | `child_id` sudah dicatat, kiriman ke pelaksana **belum terkonfirmasi diterima** (outbox) | mungkin |
| `waiting` | pelaksana menerima child (HTTP 200/202); menunggu status terminal | ya |
| `stopping` | timeout langkah; cancel child diminta; menunggu konfirmasi terminal | ya, sampai terkonfirmasi |
| `backoff` | child attempt sebelumnya **sudah terminal**; menunggu `not_before` sebelum attempt berikut | tidak |

**Peran child (`current.role`):** `main` = langkah itu sendiri; `repair` = technician langkah agent (R31/R32).
`current.round` = putaran perbaikan (0 = belum). Fase, timeout, dan retry berlaku sama untuk kedua peran, memakai
`timeout_s`/`retries` milik child yang aktif. `child_id`: `o-<run>-<i>-<a>` (putaran 0),
`o-<run>-<i>-t<n>-<a>` (technician putaran n), `o-<run>-<i>-q<n>-<a>` (langkah agent diulang putaran n).

**Invarian utama (MUST):** attempt `a+1` hanya dibuat dari fase `backoff`, dan `backoff` hanya dimasuki setelah
child attempt `a` terkonfirmasi terminal (`completed`/`failed`/`cancelled` di pelaksana). Jadi tidak pernah ada dua
attempt aktif untuk satu langkah.

## 3. Event

| Event | Sumber | Isi |
|---|---|---|
| `create` | API | pipeline snapshot, input, data_class |
| `dispatch_accepted` | adapter.dispatch → HTTP 200/202 | status child saat diterima |
| `dispatch_rejected` | adapter.dispatch → HTTP 400/401/403/404 (permanen; 401 = key orkestrator salah) | pesan error |
| `dispatch_transient` | adapter.dispatch → 5xx/timeout/jaringan | — (tidak mengubah state; hanya backoff kirim ulang) |
| `child_succeeded` | adapter.status → `completed` (agent: `passed=true`) | output |
| `child_checks_failed` | adapter.status → agent `completed` + `passed=false` | ringkasan |
| `child_failed` | adapter.status → `failed` (pelaksana sudah menyerah, DLQ) | error |
| `child_cancelled` | adapter.status → `cancelled` | — |
| `child_missing` | adapter.status → 404/`unknown` padahal child pernah diterima | — |
| `deadline_passed` | pemindai: `now ≥ current.deadline` | — |
| `grace_passed` | pemindai: `now ≥ current.cancel_deadline` | — |
| `backoff_elapsed` | pemindai: `now ≥ current.not_before` | — |
| `dispatch_giveup` | pemindai: fase `dispatching` lebih lama dari `DISPATCH_GIVEUP_S` | — |
| `input_unavailable` | engine saat membangun input dispatch: output sumber (ref) tidak bisa diambil/diverifikasi | pesan error |
| `tick` | pemindai, tiap putaran | — (hanya memicu kirim ulang idempoten; tidak pernah menulis) |
| `cancel_request` | API | by, reason |
| `approve` / `reject` | API (scope `runs:approve`) | by, comment |
| `sweep` | pemindai: run terminal, `finished_at + RETENTION` lewat | — |

Event waktu (`deadline_passed`, `grace_passed`, `backoff_elapsed`, `dispatch_giveup`) diperiksa ulang oleh `decide`
terhadap `now`; terlalu dini → diabaikan.

**Event basi (MUST):** setiap event `child_*`/`dispatch_*` membawa `child_id`. Bila `child_id ≠ current.child_id`
→ diabaikan (tanpa tulis). Ini satu-satunya aturan untuk hasil ganda, terlambat, atau tak berurutan.

## 4. Tabel transisi

Notasi `running/x` = status `running` fase `x`. "Lanjut" = aturan §5. Aksi dijalankan **setelah** CAS state
berhasil (kecuali dicatat lain).

| # | Dari | Event | Ke | Aksi |
|---|---|---|---|---|
| R1 | (tidak ada) | `create` | lanjut dari langkah 0 | lihat §5 |
| R2 | `running/dispatching` | `dispatch_accepted` | `running/waiting`, `deadline = now + timeout_s` | — |
| R3 | `running/dispatching` | `dispatch_transient` / `tick` | (tetap, tanpa tulis) | `tick` → kirim ulang child_id sama (idempoten) |
| R4 | `running/dispatching` | `dispatch_rejected` | `failed` `executor_rejected` | — |
| R5 | `running/dispatching` | `dispatch_giveup` | `needs_attention` `dispatch_stuck` | alert |
| R6 | `running/waiting` | `child_succeeded` | simpan output → lanjut ke langkah berikut | lihat §5 |
| R7 | `running/waiting` | `child_failed` | sisa retry? `running/backoff` : `failed` `executor_failed` | — |
| R8 | `running/waiting` | `child_checks_failed` (tanpa `repair` / putaran habis) | `failed` `checks_failed` (tidak di-retry: deterministik; perbaikan lewat R31) | — |
| R9 | `running/waiting` | `deadline_passed` | `running/stopping`, `cancel_deadline = now + CANCEL_GRACE_S` | cancel child |
| R10 | `running/waiting` | `child_cancelled` | `failed` `child_cancelled_externally` | — |
| R11 | `running/waiting` | `child_missing` | `needs_attention` `child_lost` | alert |
| R12 | `running/stopping` | `child_cancelled` | sisa retry? `running/backoff` : `failed` `step_timeout` | — |
| R13 | `running/stopping` | `child_succeeded` | **hasil terlambat diterima**: sama dengan R6 | — |
| R14 | `running/stopping` | `child_failed` | sama dengan R7 | — |
| R15 | `running/stopping` | `child_checks_failed` | `failed` `checks_failed` | — |
| R16 | `running/stopping` | `grace_passed` atau `child_missing` | `needs_attention` `cancel_unconfirmed` | alert |
| R17 | `running/stopping` | (tiap pindai) | (tetap) | cancel child lagi (idempoten) |
| R18 | `running/backoff` | `backoff_elapsed` | `running/dispatching`, `attempt+1`, `child_id` baru | dispatch |
| R19 | `running/dispatching`, `/waiting`, `/stopping` | `cancel_request` | `cancelling`, `cancel_deadline = now + CANCEL_GRACE_S` | cancel child |
| R20 | `running/backoff` | `cancel_request` | `cancelled` | — (child terakhir sudah terminal) |
| R21 | `cancelling` | `child_cancelled` / `child_succeeded` / `child_failed` / `child_checks_failed` | `cancelled` (status akhir child dicatat di history) | — |
| R22 | `cancelling` | `grace_passed` | `needs_attention` `cancel_unconfirmed` | alert |
| R23 | `cancelling` | (tiap pindai) | (tetap) | cancel child lagi (idempoten) |
| R24 | `awaiting_approval` | `approve` | catat `decision` → lanjut ke langkah berikut | lihat §5 |
| R25 | `awaiting_approval` | `reject` | catat `decision` → `failed` `rejected_by_reviewer` | — |
| R26 | `awaiting_approval` | `cancel_request` | `cancelled` | — |
| R27 | `needs_attention` | `cancel_request` | `cancelled` (history: "status child tidak pasti") | cancel child best-effort |
| R28 | terminal | `sweep` | (key dihapus, CAS `last=rev`) | — |
| R29 | non-terminal | `sweep` | (tetap; **run aktif tidak pernah dihapus**) | — |
| R30 | `running/dispatching` | `input_unavailable` | `failed` `input_unavailable` | — |
| R31 | `running/waiting`/`stopping`, role `main`, langkah agent ber-`repair`, `round < max_rounds` | `child_checks_failed` | `running/dispatching` role `repair`, `round+1`, attempt 1; ringkasan tes → `outputs[<langkah agent>]` | dispatch technician |
| R32 | `running/waiting`/`stopping`, role `repair` | `child_succeeded` | simpan `outputs[<technician>]` → `running/dispatching` role `main`, round sama, attempt 1 | dispatch langkah agent dengan diff baru |

### Transisi tidak sah (MUST ditolak, tanpa tulis)

| Dari | Event | Respons API |
|---|---|---|
| selain `awaiting_approval` | `approve` / `reject` | 409 `invalid_transition` |
| `cancelled` | `cancel_request` | 200 (idempoten, tanpa tulis) |
| `succeeded` / `failed` | `cancel_request` | 409 `invalid_transition` |
| `cancelling` | `cancel_request` | 202 (sudah berjalan, tanpa tulis) |
| apa pun | event `child_*` dengan `child_id` basi | diabaikan |
| `needs_attention` | event apa pun selain `cancel_request` / `sweep` | diabaikan (keputusan manusia) |

## 5. Aturan "lanjut ke langkah berikut" (dipakai R1, R6, R13, R24)

Untuk langkah `i` berikutnya (atau `i = 0` saat `create`):
1. Tidak ada langkah lagi → `succeeded`, `finished_at = now`.
2. Langkah `gate: human` → `awaiting_approval`, `current = {step: i}`.
3. Langkah otomatis → bangun input (CONTRACTS §4). Gagal (referensi output hilang/rusak) → `failed`
   `input_unavailable`. Berhasil → `running/dispatching`, `attempt = 1`, `child_id = o-<run_id>-<i>-1`, aksi
   dispatch.

## 6. Timeout dan cancel

- `deadline = accepted_at + timeout_s`: **termasuk waktu antre** di pelaksana (slot GPU penuh juga dihitung).
  Pilih `timeout_s` dengan memperhitungkan antrean.
- Cancel child = `DELETE` ke gateway pelaksana. Arti respons (dari kode gateway):
  200 = sudah `cancelled`; 202 = pemilik sedang menghentikan; 409 = sudah `completed`/`failed` (diperlakukan
  sebagai event `child_*` sesuai status). Child yang belum pernah sampai ke pelaksana → gateway menulis
  **tombstone `cancelled`**, sehingga kiriman ulang dengan `child_id` itu tidak pernah dijalankan.
- **Konfirmasi berhenti = status terminal di KV pelaksana** (dibaca lewat `GET`), bukan terkirimnya sinyal.
  Pelaksana menghentikan proses fisik sendiri (worker: task inference + lepas slot setelah verifikasi/grace;
  agent-runner: `docker rm -f` container langkah) sebelum menulis `cancelled`.
- `CANCEL_GRACE_S` default 180 dtk (> `CANCEL_SLOT_GRACE` worker 30 dtk + interval renew `NATS_ACK_WAIT/4` 15 dtk;
  agent-runner butuh waktu `docker rm` + cleanup sandbox). Lewat grace tanpa konfirmasi → `needs_attention`
  (**tidak pernah** retry atau menganggap berhasil).

## 7. Retry

- Field langkah `retries` (0..2, default 0). Jumlah attempt maks = `retries + 1`.
- Yang **bisa** di-retry: `child_failed` (R7/R14) dan timeout yang terkonfirmasi berhenti (R12).
- `checks_failed` tidak di-retry dengan input sama; bila langkah punya `repair`, technician membuat input baru (R31).
- Yang **tidak pernah** di-retry: `checks_failed` tanpa `repair` (tes merah deterministik), `executor_rejected` (400/403:
  request salah/kebijakan), `child_cancelled_externally`, `input_unavailable`.
- Kegagalan kirim (`dispatch_transient`) **bukan** attempt baru: child_id sama dikirim ulang (idempoten).
- Backoff attempt: `d = min(RETRY_MAX_S, RETRY_BASE_S × 2^(a−1))`, `not_before = now + d/2 + uniform(0, d/2)`
  (equal jitter). Default `RETRY_BASE_S=30`, `RETRY_MAX_S=600`.
- Alasan default 0: ai-queue-worker **sudah** me-retry di dalam (retry HTTP per delivery + `MAX_PROCESSING_ATTEMPTS`
  sebelum DLQ), agent-runner juga (`MAX_ATTEMPTS`). Status `failed` dari pelaksana berarti retry pelaksana sudah
  habis; retry orkestrator di atasnya mengalikan beban (retry amplification).
- **Anggaran run (pengganti run deadline dinamis):** saat validasi pipeline,
  `Σ (timeout_s + CANCEL_GRACE_S) × (retries + 1) + Σ retries × RETRY_MAX_S ≤ MAX_RUN_BUDGET_S` (default 24 jam,
  di luar waktu tunggu gerbang manusia). Pipeline yang melanggar ditolak saat start.

## 8. Gerbang manusia

- Hanya klien ber-scope `runs:approve`. `decision = {action, by, at, comment}` disimpan di record run + baris
  `history` + log audit.
- Tidak ada timeout gerbang di V1: run boleh menunggu tanpa batas (tidak ada TTL pada run aktif). Alert usia
  tunggu lewat metrik (`orch_approval_wait_seconds`).
- Persetujuan **tidak** memicu merge/push/deploy apa pun; ia hanya melanjutkan ke langkah berikut (atau
  `succeeded`).

## 9. Error code (kanonik)

| Code | Status akhir | Arti |
|---|---|---|
| `executor_rejected` | failed | gateway menolak child (400/401/403/404 saat dispatch) |
| `executor_failed` | failed | pelaksana `failed` dan retry langkah habis |
| `checks_failed` | failed | agent-runner `passed=false` |
| `step_timeout` | failed | timeout, child terkonfirmasi berhenti, retry habis |
| `child_cancelled_externally` | failed | child dibatalkan pihak lain (bukan orkestrator) |
| `input_unavailable` | failed | output langkah sebelumnya tidak bisa diambil/diverifikasi |
| `rejected_by_reviewer` | failed | reject di gerbang |
| `dispatch_stuck` | needs_attention | kiriman tidak terkonfirmasi selama `DISPATCH_GIVEUP_S` (default 24 jam) |
| `child_lost` | needs_attention | child pernah diterima tapi pelaksana tidak mengenalnya lagi |
| `cancel_unconfirmed` | needs_attention | cancel tidak terkonfirmasi dalam `CANCEL_GRACE_S` |

Error code API (bukan status run) ada di CONTRACTS §2.
