# Developer README (Web UI + Terminal)

## Start Web UI (Docker Launcher)

First run generates `docker/data/config.json` then exits:

```bash
docker compose -f docker/docker-compose.yml --profile launcher up
```

Set your API keys:

```bash
vim docker/data/config.json
```

Start:

```bash
docker compose -f docker/docker-compose.yml --profile launcher up -d
```

Open:

- http://localhost:18800

Useful:

```bash
docker compose -f docker/docker-compose.yml logs -f
docker compose -f docker/docker-compose.yml --profile launcher down
```

## Run in terminal (Docker)

Ensure `config/config.json` exists (this compose file bind-mounts it into the container):

```bash
cp config/config.example.json config/config.json
vim config/config.json
```

Note: `api_keys` must be an array (not a single string), e.g. `"api_keys": ["sk-or-..."]`.

One-shot:

```bash
docker compose -f docker/docker-compose.yml run --rm picoclaw-agent -m "hi"
```

Interactive:

```bash
docker compose -f docker/docker-compose.yml run --rm picoclaw-agent
```

Run gateway:

```bash
docker compose -f docker/docker-compose.yml --profile gateway-full up -d
docker compose -f docker/docker-compose.yml logs -f picoclaw-gateway-full
```
