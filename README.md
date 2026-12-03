# Servidor multiplayer – Sobrenatural: A Caçada

Servidor WebSocket em **Node.js puro** (sem `npm install`, sem dependências). Node 18+.

## Rodar
```bash
node server.js            # porta 8080 (ou PORT=9000 node server.js)
node test/test.js         # testes automáticos (20 cenários)
```
`GET /health` devolve `{"ok":true,"rooms":N}` (use como health check).

## Publicar na internet (para jogar com amigos fora da sua rede)
O Android precisa de um endereço público. O mais fácil é uma hospedagem gratuita/barata com Node:

* **Render.com** → New + Web Service → suba esta pasta num repositório GitHub (há `render.yaml`).
  Você recebe `https://seu-app.onrender.com` → no jogo use `wss://seu-app.onrender.com`.
  (No plano grátis o serviço "dorme" após inatividade; a 1ª conexão pode levar ~30 s.)
* **Railway / Fly.io / VPS**: use o `Dockerfile` ou rode `node server.js` com `pm2`.
  Em VPS coloque Nginx/Caddy na frente para ter HTTPS (`wss://`) → Caddy: `seu.dominio { reverse_proxy localhost:8080 }`.
* **Teste em rede local (Wi-Fi)**: rode na sua máquina e use `ws://IP-DO-PC:8080` no jogo.

Depois de publicar, edite `DEFAULT_URL` em `net.gd` do jogo para o seu endereço (assim ninguém precisa digitar).

## Protocolo (JSON em texto)
Cliente → servidor: `create`, `join`, `resume`, `leave`, `start`, `end`, `p` (ping) e `r` (relay).
Servidor → cliente: `hi`, `joined`, `pl` (estado da sala), `start`, `host`, `r`, `q`, `err`.
Tipos de `r`: `s` estado do jogador, `f` tiro, `dmg` dano ao host (qualquer jogador);
`en` snapshot de inimigos, `kill`, `pk`, `gfx`, `done`, `hurt` (somente o host).

## Garantias
* Até 4 jogadores por sala, código de 5 letras sem caracteres ambíguos.
* Reconexão: a vaga fica reservada por 45 s (`GRACE_MS`); o cliente retoma com o token.
* Se o host sai de vez, o próximo jogador vira host e a sala volta ao lobby.
* Proteções: limite de tamanho de mensagem, rate limit por conexão, limite de conexões por IP,
  ping/pong e derrubada de conexões mortas, limpeza de salas vazias.
