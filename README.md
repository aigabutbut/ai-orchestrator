# ai-orchestrator

Orkestrator alur kerja **multi-langkah** di atas NATS JetStream untuk homelab AI, pasangan
[ai-queue-worker](https://github.com/aigabutbut/ai-queue-worker).

> **Status: v2** — profil agen dan flow berbentuk graf (node + sambungan) yang bisa disusun bebas di kanvas.
> Detail API dan model: [docs/v2.md](docs/v2.md). Desain v1 (pipeline tetap) tinggal sebagai riwayat di
> [docs/design.md](docs/design.md) dan [ADR 0001](docs/adr/0001-orchestrator.md).

## Apa

- **Profil agen**: nama, peran, system prompt, rute antrean (`kind`), rute cadangan, parameter model.
- **Flow**: graf node `input`, `agent`, `condition` (kata kunci atau tanya AI ya/tidak), `approval`, `output`,
  `note`. Cabang paralel jalan bersamaan; node menunggu semua sumbernya selesai.
- **Run**: menyimpan salinan flow + profil saat dimulai (edit flow tidak mengubah run yang sedang jalan).
  State tahan restart (KV NATS, CAS), timeout / retry / cancel per node, gerbang persetujuan manusia.
- Pelaksana: rute AI di ai-queue-worker (gateway `/v1/jobs`).

## Bukan

- **Bukan pengganti n8n.** n8n tetap memegang jadwal, webhook, dan integrasi; n8n cukup memicu run
  (`POST /v1/flows/{id}/runs`) dan menerima hasilnya.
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
