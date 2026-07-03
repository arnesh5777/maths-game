const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const RECONNECT_WINDOW_MS = 15000;
const WIN_SCORE = 5;

const server = http.createServer((req, res) => {
  const requestPath = req.url === '/' ? '/game.html' : req.url;
  const safePath = path.normalize(requestPath).replace(/^(\.|\/)+/, '');
  const filePath = path.join(__dirname, safePath);

  if (!filePath.startsWith(__dirname)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not found');
      return;
    }

    const ext = path.extname(filePath).toLowerCase();
    const contentType = {
      '.html': 'text/html; charset=utf-8',
      '.js': 'application/javascript; charset=utf-8',
      '.css': 'text/css; charset=utf-8'
    }[ext] || 'application/octet-stream';

    res.writeHead(200, { 'Content-Type': contentType });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ server });

const players = new Map(); // playerId -> player
const waitingPlayers = []; // players waiting for a match
const matches = new Map(); // matchId -> match
let nextPlayerId = 1;
let nextMatchId = 1;

function log(message) {
  console.log(`[server] ${message}`);
}

function broadcastMatchState(match) {
  const payload = JSON.stringify({
    type: 'state',
    matchId: match.id,
    state: {
      status: match.status,
      round: match.round,
      turn: match.turn,
      winScore: WIN_SCORE,
      players: match.players.map((player) => ({
        id: player.id,
        name: player.name,
        score: player.score,
        x: player.x,
        y: player.y,
        connected: player.connected
      }))
    }
  });

  match.players.forEach((player) => {
    if (player.connected && player.ws.readyState === WebSocket.OPEN) {
      player.ws.send(payload);
    }
  });
}

function findMatchForPlayer(playerId) {
  for (const match of matches.values()) {
    if (match.players.some((entry) => entry.id === playerId)) {
      return match;
    }
  }
  return null;
}

function createMatch(playerA, playerB) {
  const match = {
    id: `match-${nextMatchId++}`,
    status: 'playing',
    round: 1,
    turn: 0,
    players: [
      {
        id: playerA.id,
        name: playerA.name,
        ws: playerA.ws,
        connected: true,
        score: 0,
        x: 0,
        y: 0
      },
      {
        id: playerB.id,
        name: playerB.name,
        ws: playerB.ws,
        connected: true,
        score: 0,
        x: 0,
        y: 0
      }
    ]
  };

  matches.set(match.id, match);
  playerA.matchId = match.id;
  playerB.matchId = match.id;
  playerA.connected = true;
  playerB.connected = true;

  log(`Started ${match.id} between ${playerA.name} and ${playerB.name}`);

  const payload = JSON.stringify({
    type: 'match-started',
    matchId: match.id,
    you: {
      id: playerA.id,
      name: playerA.name,
      score: 0,
      x: 0,
      y: 0
    },
    opponent: {
      id: playerB.id,
      name: playerB.name,
      score: 0,
      x: 0,
      y: 0
    }
  });

  playerA.ws.send(payload);
  playerB.ws.send(payload);
  broadcastMatchState(match);
}

function endMatch(match) {
  match.status = 'ended';
  broadcastMatchState(match);
  matches.delete(match.id);
  log(`Ended ${match.id}`);
}

function handleAction(player, payload) {
  const match = matches.get(player.matchId);
  if (!match) {
    return;
  }

  const activeIndex = match.turn % 2;
  const activePlayer = match.players[activeIndex];

  if (activePlayer.id !== player.id) {
    player.ws.send(JSON.stringify({ type: 'error', message: 'Wait for your turn.' }));
    return;
  }

  const target = match.players[activeIndex];
  const other = match.players[1 - activeIndex];

  if (payload.type === 'move') {
    target.x += payload.dx || 0;
    target.y += payload.dy || 0;
  } else if (payload.type === 'score') {
    target.score += 1;
  } else {
    player.ws.send(JSON.stringify({ type: 'error', message: 'Unknown action.' }));
    return;
  }

  match.turn += 1;
  if (target.score >= WIN_SCORE) {
    const winnerName = target.name;
    const payload = JSON.stringify({ type: 'match-ended', winner: winnerName, matchId: match.id });
    match.players.forEach((entry) => {
      if (entry.connected && entry.ws.readyState === WebSocket.OPEN) {
        entry.ws.send(payload);
      }
    });
    endMatch(match);
    return;
  }

  broadcastMatchState(match);
}

wss.on('connection', (ws) => {
  const playerId = `player-${nextPlayerId++}`;
  let player = {
    id: playerId,
    name: 'Guest',
    ws,
    connected: true,
    matchId: null,
    reconnectUntil: null
  };

  players.set(player.id, player);
  log(`Client connected: ${player.id}`);

  ws.on('message', (raw) => {
    try {
      const message = JSON.parse(raw.toString());

      if (message.type === 'join') {
        const requestedPlayerId = message.playerId || null;
        let activePlayer = player;

        if (requestedPlayerId && players.has(requestedPlayerId)) {
          const existing = players.get(requestedPlayerId);
          if (existing && (!existing.connected || existing.ws.readyState !== WebSocket.OPEN)) {
            activePlayer = existing;
            activePlayer.ws = ws;
            activePlayer.connected = true;
            activePlayer.name = message.name || activePlayer.name;
            activePlayer.matchId = activePlayer.matchId || null;
            players.set(activePlayer.id, activePlayer);
            log(`${activePlayer.name} reconnected via saved id ${activePlayer.id}`);
            if (activePlayer.matchId) {
              const match = matches.get(activePlayer.matchId);
              if (match) {
                broadcastMatchState(match);
              }
            }
          }
        }

        player = activePlayer;
        player.name = message.name || `Player ${player.id}`;
        player.ws = ws;
        player.connected = true;
        players.set(player.id, player);

        ws.send(JSON.stringify({ type: 'joined', playerId: player.id }));

        const existingMatch = player.matchId ? matches.get(player.matchId) : null;
        if (existingMatch) {
          broadcastMatchState(existingMatch);
          return;
        }

        if (waitingPlayers.length > 0) {
          const opponent = waitingPlayers.shift();
          createMatch(player, opponent);
        } else {
          waitingPlayers.push(player);
          ws.send(JSON.stringify({ type: 'waiting', message: 'Waiting for an opponent...' }));
          log(`${player.name} queued for a match`);
        }

        return;
      }

      if (message.type === 'action') {
        handleAction(player, message);
        return;
      }

      ws.send(JSON.stringify({ type: 'error', message: 'Unknown message type' }));
    } catch (error) {
      console.error('[server] Failed to parse message:', error);
      ws.send(JSON.stringify({ type: 'error', message: 'Invalid message format.' }));
    }
  });

  ws.on('close', () => {
    const existing = players.get(player.id);
    if (!existing) {
      return;
    }

    existing.connected = false;
    players.set(existing.id, existing);

    if (existing.matchId) {
      const match = matches.get(existing.matchId);
      if (match) {
        const other = match.players.find((entry) => entry.id !== existing.id);
        if (other && other.connected && other.ws.readyState === WebSocket.OPEN) {
          other.ws.send(JSON.stringify({ type: 'opponent-disconnected', message: 'Your opponent disconnected. Reconnect to rejoin the match.' }));
        }
      }
    }

    const index = waitingPlayers.findIndex((entry) => entry.id === existing.id);
    if (index >= 0) {
      waitingPlayers.splice(index, 1);
    }

    setTimeout(() => {
      const current = players.get(existing.id);
      if (current && !current.connected) {
        players.delete(existing.id);
        log(`${existing.name} removed after disconnect timeout`);
      }
    }, RECONNECT_WINDOW_MS);

    log(`${existing.name} disconnected`);
  });

  ws.on('error', (error) => {
    console.error('[server] Socket error:', error);
  });
});

server.listen(PORT, () => {
  log(`Server listening on http://localhost:${PORT}`);
});
