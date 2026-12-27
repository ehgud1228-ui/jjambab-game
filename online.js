/* 깃허브용 온라인 연결
   방장의 브라우저가 중계소가 되고, 나머지는 방장에게 직접 연결한다 (WebRTC).
   PeerJS의 무료 서버는 서로를 찾아 줄 때 쓰고, 직접 연결이 막힌 망에서는 중계에도 쓰인다.
   방장이 나가면 남은 사람 중 한 명이 자동으로 중계소를 이어받는다. */
(() => {
  const PREFIX = 'jjambab-daejakjeon-';           // 다른 게임과 방 번호가 겹치지 않게 하는 이름표
  const OPTS = window.PEER_OPTS || {};            // 자체 PeerServer를 쓰려면 여기에 host, port, path를 넣는다
  const MAX = 6000, MAXP = 12;
  const wait = ms => new Promise(r => setTimeout(r, ms));
  const fail = code => Object.assign(new Error(code), { code });

  function open(id) {                             // Peer 하나를 만들고 서버에 등록될 때까지 기다린다
    return new Promise((ok, no) => {
      const p = id ? new Peer(id, OPTS) : new Peer(OPTS);
      const t = setTimeout(() => { p.destroy(); no(fail('server')); }, 12000);
      p.once('open', () => { clearTimeout(t); p.off('error', bad); ok(p); });
      const bad = e => { clearTimeout(t); p.destroy(); no(fail(e.type === 'unavailable-id' ? 'taken' : 'server')); };
      p.on('error', bad);
    });
  }

  async function join(name, how = 'back') {       // how: make(새 방), join(있는 방), back(다시 들어가기)
    const me = Math.random().toString(36).slice(2, 12), id = PREFIX + name;
    const people = new Map(), subs = new Set(), links = new Set();
    let mine = {}, peer = null, up = null, isHub = false, live = false, left = false, queued = false, fired = false, heard = 0;
    people.set(me, { peer: me, sameTab: true, isMe: true, presence: {} });

    const fire = () => { if (fired) return; fired = true; queueMicrotask(() => { fired = false; const s = [...people.values()]; subs.forEach(f => f.fn({ peers: s })); }); };
    const put = (c, m) => { try { if (c.open) c.send(m); } catch (e) {} };
    const spread = (m, except) => links.forEach(c => c !== except && put(c, m));
    const flush = () => { if (queued) return; queued = true; setTimeout(() => { queued = false; const m = { p: me, d: mine }; isHub ? spread(m) : up && put(up, m); }, 40); };
    const good = m => m && typeof m === 'object' && typeof m.p === 'string' && m.p.length < 20 && m.p !== me;
    const take = m => { if (!m.d || typeof m.d !== 'object' || (!people.has(m.p) && people.size >= MAXP)) return false; people.set(m.p, { peer: m.p, sameTab: false, isMe: false, presence: m.d }); fire(); return true; };
    const drop = p => { if (p && p !== me && people.delete(p)) fire(); };

    async function beHub() {
      const p = await open(id); peer = p; isHub = true; live = true;
      p.on('connection', c => {
        if (links.size >= MAXP) return c.close();
        const gone = () => { if (!links.delete(c)) return; drop(c.who); if (c.who) spread({ p: c.who, bye: 1 }); };
        c.on('open', () => { links.add(c); c.seen = Date.now(); people.forEach(q => put(c, { p: q.peer, d: q.presence })); });
        c.on('data', m => { c.seen = Date.now(); if (!good(m) || (c.who && c.who !== m.p) || JSON.stringify(m).length > MAX) return; if (!c.who && people.has(m.p)) return c.close(); c.who = m.p; if (m.bye) return c.close(); if (take(m)) spread(m, c); });
        c.on('close', gone); c.on('error', gone);
      });
      p.on('disconnected', () => { if (!left && !p.destroyed) setTimeout(() => { try { p.reconnect(); } catch (e) {} }, 1500); });
      p.on('error', e => { if (e.type === 'unavailable-id' && peer === p) lost(); });
    }

    async function beGuest(limit) {
      const p = await open();
      await new Promise((ok, no) => {
        const c = p.connect(id, { reliable: true, serialization: 'json' });
        const t = setTimeout(() => { p.destroy(); no(fail('blocked')); }, limit);
        p.on('error', e => { clearTimeout(t); if (!live) { p.destroy(); no(fail(e.type === 'peer-unavailable' ? 'no_room' : 'server')); } });
        c.on('open', () => { clearTimeout(t); peer = p; up = c; isHub = false; live = true; heard = Date.now(); put(c, { p: me, d: mine }); ok(); });
        c.on('data', m => { heard = Date.now(); if (!good(m)) return; m.bye ? drop(m.p) : take(m); });
        c.on('close', () => up === c && lost());
      });
    }

    async function enter(kind) {
      if (kind === 'make') return beHub();
      if (kind === 'join') return beGuest(12000);
      /* back: 비어 있으면 내가 중계소가 되고, 누가 이미 맡았으면 거기로 들어간다. 될 때까지 되풀이한다 */
      let last;
      for (let i = 0; i < 10 && !left; i++) {
        try { return await beHub(); } catch (e) { last = e; }
        if (last.code === 'taken') try { return await beGuest(6000); } catch (e) { last = e; }
        await wait(400 + Math.random() * 900);
      }
      throw last || fail('server');
    }

    async function lost() {                       // 중계소가 사라졌을 때: 누가 이어받을지 자연스럽게 정해진다
      if (left || !live) return;
      live = false; up = null; isHub = false; links.clear(); const old = peer; peer = null; old?.destroy();
      for (const k of [...people.keys()]) drop(k);
      await wait(200 + Math.random() * 1200);
      try { await enter('back'); if (left) return peer?.destroy(); flush(); fire(); return; } catch (e) {}
      if (!left) { left = true; subs.forEach(f => f.err?.({ code: 'upstream_error', message: '' })); }
    }

    const beat = setInterval(() => {              // 살아 있는지 서로 확인
      if (!live) return; const now = Date.now();
      if (isHub) { spread({ p: 'hub', beat: 1 }); links.forEach(c => { if (now - c.seen > 25000) c.close(); }); }
      else if (up) { put(up, { p: me, d: mine }); if (now - heard > 20000) lost(); }
    }, 4000);
    const bye = () => { if (up) put(up, { p: me, bye: 1 }); peer?.destroy(); };
    addEventListener('pagehide', bye);

    try { await enter(how); } catch (e) { clearInterval(beat); removeEventListener('pagehide', bye); throw e; }
    return {
      name,
      async presence(patch) { const n = { ...mine }; for (const k in patch) patch[k] === null ? delete n[k] : n[k] = patch[k]; if (JSON.stringify(n).length > MAX - 100) throw fail('invalid_argument'); mine = n; people.set(me, { ...people.get(me), presence: n }); flush(); fire(); },
      peers: () => [...people.values()],
      onPeers(fn, err) { const f = { fn, err }; subs.add(f); fire(); return () => subs.delete(f); },
      connected: () => live,
      async leave() { left = true; live = false; clearInterval(beat); removeEventListener('pagehide', bye); subs.clear(); const p = peer; if (up) put(up, { p: me, bye: 1 }); setTimeout(() => p?.destroy(), 150); }
    };
  }

  const lobby = { join, peers: () => [], onPeers(fn) { queueMicrotask(() => fn({ peers: [] })); return () => {}; }, presence: async () => {}, connected: () => true };
  window.JB_WEB = true;                           // 게임에 '깃허브판'임을 알린다
  window.claude = { use: async n => n === 'room' && window.Peer && window.RTCPeerConnection ? lobby : null };
})();
