Bet-Ter es un proyecto de amigos para amigos, una liga de apuesta ideal para tus pequeños ludópatas.

## Arrancar con Docker

```
echo "BETTER_SECRET_KEY=$(openssl rand -hex 32)" > .env
echo "BETTER_INVITE_CODE=$(openssl rand -hex 6)" >> .env
docker compose up -d --build
```

Abre http://localhost:8000. La base de datos y los avatares se guardan en volúmenes; `docker compose down -v` los borra.
