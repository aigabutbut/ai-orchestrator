# Tes penerimaan — ai-orchestrator V1

Level: **U** = unit (tanpa I/O), **F** = engine dengan fake KV + fake adapter, **N** = nats-server asli,
**E** = E2E kontrak dengan image pelaksana dipin (IMPLEMENTATION_PLAN §6). Fake/stub **bukan** bukti kompatibilitas
dengan pelaksana; hanya level E yang membuktikannya.

## 1. Tes unit (langkah 1)

| ID | Tes | Lulus bila |
|---|---|---|
| U-P1 | pipeline valid (`examples/pipelines.json`) dimuat | model terisi, hash 64 hex |
| U-P2 | setiap aturan CONTRACTS §4 dilanggar satu per satu (field asing, nama ganda, `input_from` ke langkah sesudahnya/agent, `patch_from` ke non-ai, `retries` 3, `timeout_s` 5, 11 langkah, hanya gate; kind cloud dicek di langkah 4 lewat `/v1/routes`) | `ValueError` dengan pesan menyebut field |
| U-P3 | hash tidak berubah bila urutan key JSON berbeda; berubah bila nilai berubah | — |
| U-P4 | anggaran > `MAX_RUN_BUDGET_S` | ditolak |
| U-M1 | `child_id` untuk `run_id` terpanjang, langkah 9, attempt 3 | ≤ 128 & cocok `JOB_ID_PATTERN` |
| U-M2 | record run JSON round-trip; `schema_version` lebih baru | ditolak jelas |
| U-M3 | input: `repo` wajib bila ada langkah agent; `text` > 64 KB ditolak | — |
| U-M4 | fingerprint sama untuk request identik; beda bila `input`/`data_class`/hash beda | — |

## 2. Tes transisi state (langkah 1)

Table-driven: satu kasus per baris STATE_MACHINE §4 dan §4 "tidak sah".

| ID | Baris | Cek tambahan |
|---|---|---|
| T-R1..T-R32 | R1..R32 (termasuk technician: putaran habis, timeout/retry milik technician, cancel saat perbaikan, fallback sumber `technician` → builder) | state baru, aksi, `history` +1 baris, `error.code` sesuai §9 |
| T-INV1..T-INV6 | tabel "transisi tidak sah" | tidak ada state baru (None), respons sesuai |
| T-STALE | event `child_*` dengan child_id basi di setiap fase | None |
| T-PROP | 2.000 urutan × 25 event acak (seed tetap) | tidak pernah ada attempt baru saat fase `waiting`/`stopping`/`dispatching`; status terminal tidak pernah berubah kecuali `sweep` |
| T-RETRY | backoff attempt 1..3 dengan RNG tetap | `not_before` dalam [d/2, d]; tak pernah > `RETRY_MAX_S` |
| T-LATE | `stopping` + `child_succeeded` | output diterima, lanjut (R13) |

## 3. Tes injeksi kegagalan (FS-nn = skenario RELIABILITY_AND_SECURITY §1)

| ID | Skenario | Level | Lulus bila |
|---|---|---|---|
| FS-01 | crash sebelum dispatch | F | setelah engine baru: 1 dispatch, fase `waiting` |
| FS-02 | crash setelah CAS, sebelum POST | F | sama |
| FS-03 | crash setelah POST, sebelum CAS `waiting` | F + E | E: fake LLM dipanggil tepat 1× |
| FS-04 | child terkirim ganda | E | POST child_id sama 3×: 1 inference, 1 run agent |
| FS-05 | hasil ganda | F | output ditulis 1×, satu baris `child_succeeded` |
| FS-06 | hasil basi | U + F | tanpa tulis |
| FS-07 | crash setelah CAS hasil | F | langkah berikut di-dispatch 1× setelah restart |
| FS-08 | timeout, cancel sukses | F + E | E: attempt 2 di-POST hanya setelah GET attempt 1 = `cancelled` |
| FS-09 | timeout, cancel hilang | F + E | F: DELETE gagal terus → `needs_attention cancel_unconfirmed` setelah grace; E: sinyal `ai.control.cancel` diblok → worker tetap berhenti lewat KV |
| FS-10 | attempt lama masih jalan | F + E | E: fake LLM mengabaikan putus koneksi → tidak ada POST attempt 2 selama `stopping` |
| FS-11 | NATS mati | N + E | stop nats-server 30 dtk: API 503, tidak ada transisi; nyala lagi: run selesai |
| FS-12 | lease kedaluwarsa | F + N | engine B mengambil alih setelah TTL; run selesai, tanpa attempt dobel |
| FS-13 | leader basi menulis | F | dua engine pada fake KV yang sama, jam diatur: setiap attempt ≤ 1 child; semua transisi lolos validator tabel |
| FS-14 | restart saat approval | F | approve setelah engine baru → `succeeded` |
| FS-15 | pipeline berubah | F | run lama memakai snapshot H1 walau loader memuat H2 / pipeline dihapus |
| FS-16 | submit ganda | F + N + E | 200 identik; 409 beda; 20 create bersamaan → 1 record |
| FS-17 | ref hasil kedaluwarsa | F + E | E: hasil besar, hapus pesan dari stream (admin) → `failed input_unavailable`, tanpa child langkah berikut |
| FS-18 | data sensitif | U + E | U: `data_class` hanya `sensitive`/`normal`, tidak bisa diubah; E: klien `orchestrator` POST kind cloud → 403 → `failed executor_rejected`; stream `jobs.ai.cloud.>` kosong |

## 4. Tes integrasi NATS (langkah 2, level N)

| ID | Tes | Lulus bila |
|---|---|---|
| N-1 | `RunStore.create` dua kali key sama | kedua gagal dengan konflik |
| N-2 | `update` dengan revisi basi | konflik, nilai tidak berubah |
| N-3 | `keys()` setelah 20 run | 20 key (engine memilah status sendiri; sweep butuh run terminal juga) |
| N-4 | sweep: terminal tua dihapus, aktif tua tidak | — |
| N-5 | user `aiq-orchestrator` (setelah langkah 5) | KV `ORCH_*` OK; publish `jobs.ai.kind.general` dan tulis `$KV.AI_JOB_STATE.x` ditolak (violation) |

## 5. Tes kontrak adapter (langkah 3 unit, langkah 6 nyata)

| ID | Tes | Level |
|---|---|---|
| A-1 | dispatch AI: body persis CONTRACTS §5.1 (schema 3, `data_class`, tanpa `routing`) | U (rekam request) + E |
| A-2 | dispatch agent: body CONTRACTS §5.2, `patch` dari output | U + E |
| A-3 | pemetaan status: setiap nilai `status` gateway → hasil adapter | U + E |
| A-4 | cancel: 200/202/409 → Cancelled/Cancelling/AlreadyTerminal | U + E |
| A-5 | `fetch_output`: sha256 cocok / beda / hilang | U + E |
| A-6 | key gateway salah → 401 → `Rejected` (konfigurasi salah, bukan transient) | U + E |

## 6. Skenario E2E

| ID | Skenario | Lulus bila |
|---|---|---|
| E-1 | pipeline ai → agent → human, approve | `succeeded`; history lengkap; `decision.by` = klien approve |
| E-2 | sama, reject | `failed rejected_by_reviewer` |
| E-3 | cancel run saat langkah ai `processing` | `cancelled`; job di KV pelaksana `cancelled`; slot dilepas |
| E-4 | cancel run saat `dispatching` (gateway mati), lalu gateway hidup | tombstone: child tidak pernah dijalankan |
| E-5 | langkah agent `passed=false` terus | technician jalan 2×, lalu `failed checks_failed` |
| E-7 | langkah agent merah lalu hijau setelah technician | `security` menerima diff technician; `succeeded` setelah approve |
| E-6 | restart orkestrator di setiap fase (kill -9 acak, 20×) | semua run berakhir benar; tidak ada child ganda |

Setiap skenario wajib (18) tercakup: FS-01..FS-18 di §3.
