# ai-orchestrator

Orkestrator alur kerja **multi-langkah** di atas NATS JetStream untuk homelab AI, pasangan
[ai-queue-worker](https://github.com/aigabutbut/ai-queue-worker).

> **Status: langkah 1** (spesifikasi teruji: model, validasi pipeline, state machine). Belum ada service.
> Alur pertama: software factory CoffeTip. Rencana: [docs/planning/](docs/planning/PRD.md), keputusan: [ADR 0001](docs/adr/0001-orchestrator.md).

## Apa

- Menjalankan **run** berisi beberapa langkah berurutan, misalnya architect → qa → review manusia.
- State run tahan restart (KV NATS, tulis dengan CAS), timeout / retry / cancel per langkah, dan gerbang
  persetujuan manusia.
- Pelaksana **pluggable** lewat adapter. Versi pertama: rute AI di ai-queue-worker dan agent-runner.
  Berikutnya: n8n (webhook), lalu kandidat harness agen lain.

## Bukan

- **Bukan pengganti n8n.** n8n tetap memegang jadwal, webhook, dan integrasi; n8n cukup memicu run
  (`POST /v1/runs`) dan menerima hasilnya.
- Bukan scheduler, autoscaler, atau alat deploy. Orkestrator tidak pernah merge, push ke main, atau deploy.

## Hubungan dengan ai-queue-worker

Repo ini **tidak meng-import kode** ai-queue-worker. Yang dipakai bersama hanya kontraknya:

- subject NATS dan JSON job / hasil / DLQ;
- event job, sinyal cancel, dan pola lease
  ([ADR 0001 ai-queue-worker](https://github.com/aigabutbut/ai-queue-worker/blob/main/docs/adr/0001-control-plane.md));
- user dan izin NATS, yang tetap diatur di `docker-compose.nats.yml` ai-queue-worker.

Kecocokan kontrak dijaga oleh tes E2E yang menjalankan image ai-queue-worker versi tertentu (langkah 6 di desain).

## Prinsip

Hanya pola orkestrasi yang sudah teruji: Temporal (state + riwayat tahan restart), AWS Step Functions (definisi
alur deklaratif, retry, timeout), Netflix Conductor (pelaksana terpisah), transactional outbox dan idempotent
consumer. Setiap pola baru di PR wajib menyebut rujukannya.

## Pengembangan

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check src tests && pytest -q
```

## Lisensi

Apache-2.0, lihat [LICENSE](LICENSE).
