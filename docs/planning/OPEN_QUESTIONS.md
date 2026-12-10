# Pertanyaan terbuka — ai-orchestrator V1

Setiap butir punya **default konservatif** yang dipakai dokumen lain sampai pemilik memutuskan.

## Keputusan yang butuh pemilik

| # | Pertanyaan | Default konservatif | Memengaruhi |
|---|---|---|---|
| Q1 | ~~Alur nyata pertama?~~ **DIPUTUSKAN 2026-12-10:** software factory CoffeTip dipicu label issue (`examples/pipelines.json`) | — | PRD §2/§4, langkah 7 |
| Q2 | **DIPUTUSKAN: gateway HTTP.** ~~Setujui D1:~~ integrasi pelaksana lewat **gateway HTTP**, NATS hanya untuk state orkestrator? (brief menyebut "NATS-based integration" non-negotiable) | gateway HTTP (alasan TECHNICAL_DESIGN §3, §9 D1). Alternatif NATS langsung butuh: tulis ulang `request_cancel` atas KV pelaksana, baca KV `AI_JOB_STATE`/`AGENT_JOB_STATE`, 2 durable, ACL publish subject rute + `ai.control.cancel` | semua dokumen |
| Q3 | Retensi run terminal 30 hari cukup? | 30 hari, tanpa arsip | D2 |
| Q4 | **DIPUTUSKAN: tombol Telegram via n8n** (kendali di ADR 0001 §6). ~~Siapa yang boleh approve, lewat apa?~~ (HTTP langsung, Telegram via n8n, dashboard) | hanya key pemilik ber-scope `runs:approve`; n8n tidak memegangnya. Approve lewat Telegram = n8n memegang key approve → mengurangi arti gerbang; butuh keputusan eksplisit | D12, keamanan |
| Q5 | **DIPUTUSKAN 2026-12-10 (pemilik): fallback cloud, opt-in per run.** Langkah AI dengan `fallback_kind` (butuh `retries ≥ 1`) di run `data_class: normal`: attempt 1 lokal + `routing.escalate_on_fail` (jawaban terpotong dioper worker ke cloud), retry (gagal/timeout, mis. PC mati) memakai `fallback_kind`. Run `sensitive` (default) tidak pernah ke cloud. Butuh klien gateway `orchestrator` diizinkan kind cloud. | — | F12, D1 |
| Q6 | Gateway agent-runner hanya punya satu `GATEWAY_API_KEY` bersama n8n. Tambah tabel klien seperti gateway AI? | pakai key bersama di V1 (audit sumber hilang di sisi agent-runner); tabel klien = PR terpisah di ai-queue-worker bila diminta | keamanan |
| Q9 | `checks_failed` (tes merah) → run `failed`, atau lanjut ke gerbang review dengan status merah? | `failed` (tidak ada percabangan di V1) | STATE_MACHINE R8 |

## Asumsi yang belum diverifikasi

| # | Asumsi | Cara verifikasi | Default |
|---|---|---|---|
| Q7 | Runner GitHub Actions bisa menjalankan agent-runner (butuh Docker untuk sandbox langkah) | coba di langkah 6 | bila tidak bisa: E2E agent memakai mode tanpa sandbox bila ada, atau uji agent hanya di homelab (dicatat sebagai celah bukti) |
| Q8 | Image `ghcr.io/aigabutbut/agent-runner:sha-ac716d9` terbit (CI publish per commit main) | `docker manifest inspect` | pin ke tag yang LIVE di VM 101 (`sha-0bcb3ef`) |
| Q10 | ~~agent-runner menyelesaikan cancel milik pemilik yang mati~~ **TERVERIFIKASI** di kode: `agent_runner/processor.py` @ `ac716d9` baris ±160 menulis `cancelled` untuk `running` + `cancel_requested` saat delivery berikut. Sisa risiko: delivery NATS sudah habis (`max_deliver`) → tetap `running` → R16 `needs_attention` | — | — |
| Q11 | Port 8093 / 9121 di VM 100 bebas | cek `ss -ltn` saat langkah 7 | pilih port lain |
| Q12 | `GET /v1/jobs/{id}` mengembalikan `result` untuk hasil besar (dibaca gateway dari stream lewat `result_ref`) selama pesan masih ada di `AI_JOBS` | E2E FS-17 | bila tidak: `input_unavailable` |
| Q13 | Batas `INLINE_OUTPUT_MAX` 32 KB cukup untuk output langkah architect | ukur di alur nyata | 32 KB; lebih besar → ref |
| Q14 | `deadline` termasuk waktu antre GPU dapat diterima | amati alur nyata | ya; `timeout_s` dipilih longgar |

## Dependensi yang hilang

- Belum ada alur nyata (Q1) → milestone 7 tidak bisa dijadwalkan.
- Repo ai-queue-worker harus menerima PR langkah 5 (user NATS) sebelum langkah 6.
- Tidak ada bukti dari Hermes kanban / OpenClaw / OpenBot (di luar V1; tidak dibutuhkan).

## Risiko yang butuh persetujuan pemilik

- Deviasi D1 (Q2), D2 (Q3), D12 (Q4) — TECHNICAL_DESIGN §9.
- Langkah 7 menyentuh NATS live (redeploy stack 1 me-restart NATS ±2 dtk) dan `GATEWAY_CLIENTS_JSON` stack 1/2.
