/* Bewusst ES5: muss auf iOS 12 (iPhone 6) laufen. */
(function () {
'use strict';
var CFG = window.GLOCKE_TEST || {
  mqtt: ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'],
  ntfy: 'https://ntfy.sh'
};
function $(id) { return document.getElementById(id); }
function rnd(n) {
  var a = new Uint8Array(n), s = '';
  crypto.getRandomValues(a);
  for (var i = 0; i < n; i++) s += ('0' + a[i].toString(16)).slice(-2);
  return s;
}
function utf(s) {
  s = unescape(encodeURIComponent(s));
  var a = new Uint8Array(s.length);
  for (var i = 0; i < s.length; i++) a[i] = s.charCodeAt(i);
  return a;
}
function hex(buf) {
  var a = new Uint8Array(buf), s = '';
  for (var i = 0; i < a.length; i++) s += ('0' + a[i].toString(16)).slice(-2);
  return s;
}
function load(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
function save(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }

/* ---------- Übertragungswege. Jeder: send(text), kick(), up ---------- */

// Minimaler MQTT-3.1.1-Client (QoS 0) über WebSocket.
function Mqtt(url, topic, onText) {
  var self = this, ws = null, buf = [], last = 0, born = 0, wait = 1000, timer = null;
  self.up = false;
  function str(s) { var b = utf(s); return [b.length >> 8, b.length & 255].concat([].slice.call(b)); }
  function pkt(type, body) {
    var n = body.length, len = [];
    do { var d = n % 128; n = Math.floor(n / 128); len.push(n ? d | 128 : d); } while (n);
    if (ws && ws.readyState === 1) ws.send(new Uint8Array([type].concat(len, body)).buffer);
  }
  function drop() {
    var old = ws; ws = null; self.up = false;
    if (old) { old.onopen = old.onclose = old.onerror = old.onmessage = null; try { old.close(); } catch (e) {} }
    clearTimeout(timer);
    timer = setTimeout(open, wait);
    wait = Math.min(wait * 1.6, 8000);
  }
  function parse() {
    while (buf.length >= 2) {
      var n = 0, m = 1, i = 1, b;
      do {
        if (i >= buf.length) return;
        b = buf[i++]; n += (b & 127) * m; m *= 128;
      } while (b & 128);
      if (buf.length < i + n) return;
      var type = buf[0] >> 4, body = buf.slice(i, i + n);
      buf = buf.slice(i + n);
      if (type === 2) {
        if (body[1] !== 0) { drop(); return; }
        pkt(0x82, [0, 1].concat(str(topic), [0]));
      } else if (type === 9) {
        if (body[2] === 128) { drop(); return; }
        self.up = true; wait = 1000;
        if (self.onup) self.onup();
      } else if (type === 3) {
        var tl = body[0] * 256 + body[1];
        onText(String.fromCharCode.apply(null, body.slice(2 + tl)), self);
      }
    }
  }
  function open() {
    clearTimeout(timer);
    buf = []; born = last = Date.now();
    try { ws = new WebSocket(url, 'mqtt'); } catch (e) { drop(); return; }
    ws.binaryType = 'arraybuffer';
    ws.onopen = function () { pkt(0x10, str('MQTT').concat([4, 2, 0, 30], str('gl' + rnd(9)))); };
    ws.onmessage = function (e) {
      last = Date.now();
      buf = buf.concat([].slice.call(new Uint8Array(e.data)));
      parse();
    };
    ws.onclose = ws.onerror = drop;
  }
  self.send = function (t) { if (self.up) pkt(0x30, str(topic).concat([].slice.call(utf(t)))); };
  self.kick = function () { wait = 100; drop(); };
  setInterval(function () {
    if (!ws) return;
    var now = Date.now();
    if (!self.up && now - born > 8000) drop();
    else if (self.up && now - last > 22000) drop();
    else if (self.up) pkt(0xC0, []);
  }, 7000);
  open();
}

// ntfy: hat ein Tageslimit, deshalb nur sparsam benutzt (limited).
function Ntfy(base, topic, onText) {
  var self = this, es = null, last = 0, timer = null;
  self.up = false; self.limited = true;
  function drop() {
    self.up = false;
    if (es) { es.close(); es = null; }
    clearTimeout(timer);
    timer = setTimeout(open, 5000);
  }
  function alive() { last = Date.now(); }
  // Nach Abbruch immer ein neues EventSource: so werden alte Befehle nie nachgeliefert.
  function open() {
    clearTimeout(timer); alive();
    es = new EventSource(base + '/' + topic + '/sse');
    es.onopen = function () { alive(); self.up = true; if (self.onup) self.onup(); };
    es.addEventListener('open', alive);
    es.addEventListener('keepalive', alive);
    es.onmessage = function (e) {
      alive();
      try { onText(JSON.parse(e.data).message, self); } catch (x) {}
    };
    es.onerror = drop;
  }
  self.send = function (t) {
    try {
      var x = new XMLHttpRequest();
      x.open('POST', base + '/' + topic + '?cache=no&firebase=no');
      x.send(t);
    } catch (e) {}
  };
  self.kick = function () { drop(); clearTimeout(timer); open(); };
  setInterval(function () { if (es && Date.now() - last > 120000) drop(); }, 10000);
  open();
}

/* Signierter Funk: das Thema ist öffentlich sichtbar, ohne Geheimnis zählt aber kein Befehl. */
function Radio(secret, me, onMsg, ready) {
  var self = this, key;
  self.links = [];
  function got(text, link) {
    var o;
    try { o = JSON.parse(text); } catch (e) { return; }
    if (!o || typeof o.b !== 'string' || typeof o.s !== 'string') return;
    crypto.subtle.sign('HMAC', key, utf(o.b)).then(function (sig) {
      if (hex(sig) !== o.s) return;
      var m = JSON.parse(o.b);
      if (m.to === me) onMsg(m, link);
    });
  }
  // links: welche Wege benutzt werden
  self.send = function (m, links) {
    var b = JSON.stringify(m);
    crypto.subtle.sign('HMAC', key, utf(b)).then(function (sig) {
      var t = JSON.stringify({ b: b, s: hex(sig) });
      links.forEach(function (l) { l.send(t); });
    });
  };
  self.free = function () { return self.links.filter(function (l) { return !l.limited; }); };
  self.up = function () { return self.links.filter(function (l) { return l.up; }).length; };
  self.kick = function () { self.links.forEach(function (l) { l.kick(); }); };
  Promise.all([
    crypto.subtle.digest('SHA-256', utf('thema:' + secret)),
    crypto.subtle.importKey('raw', utf(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign'])
  ]).then(function (r) {
    var topic = 'glocke' + hex(r[0]).slice(0, 32);
    key = r[1];
    self.links = CFG.mqtt.map(function (u) { return new Mqtt(u, topic, got); });
    self.links.push(new Ntfy(CFG.ntfy, topic, got));
    ready();
  });
}

function hold(el, fn) {
  var t = null;
  function start(e) {
    e.preventDefault();
    if (el.disabled || t) return;
    el.classList.add('h');
    t = setTimeout(function () { t = null; el.classList.remove('h'); fn(); }, 1000);
  }
  function end() { clearTimeout(t); t = null; el.classList.remove('h'); }
  el.addEventListener('touchstart', start, { passive: false });
  el.addEventListener('mousedown', start);
  ['touchend', 'touchcancel', 'mouseup', 'mouseleave'].forEach(function (n) { el.addEventListener(n, end); });
}
function clock(s) { return Math.floor(s / 60) + ':' + ('0' + (s % 60)).slice(-2); }
function onVisible(fn) {
  document.addEventListener('visibilitychange', function () { if (!document.hidden) fn(); });
  window.addEventListener('online', fn);
}

/* ---------- Glocken-Handy ---------- */
var EVERY = 5; // Sekunden von Läuten zu Läuten (Aufnahme ca. 3 s hörbar, dann Pause)
function Sound(mp3) {
  var self = this, AC = window.AudioContext || window.webkitAudioContext;
  var ctx = new AC(), out = ctx.createGain(), strike, clip = null, playing = [], el;
  out.connect(ctx.destination);
  (function () { // kleines Handglöckchen: unharmonische Teiltöne, hohe klingen schneller aus
    var r = ctx.sampleRate, n = Math.floor(r * 2.5), i, k;
    var P = [[1, 1, 1.5], [1.004, .6, 1.4], [2.02, .5, 2.4], [2.76, .55, 3], [4.1, .28, 5], [5.4, .22, 7], [7.1, .1, 11]];
    strike = ctx.createBuffer(1, n, r);
    var d = strike.getChannelData(0);
    for (k = 0; k < P.length; k++) {
      var w = 2 * Math.PI * 1480 * P[k][0] / r;
      for (i = 0; i < n; i++) d[i] += .13 * P[k][1] * Math.sin(w * i) * Math.exp(-P[k][2] * 1.6 * i / r);
    }
    for (i = 0; i < 40; i++) d[i] *= i / 40;
    for (i = 0; i < 2000; i++) d[n - 1 - i] *= i / 2000;
  })();
  // Kaum hörbares Rauschen hält Lautsprecher mit Abschaltautomatik eher wach.
  (function () {
    var b = ctx.createBuffer(1, ctx.sampleRate * 2, ctx.sampleRate), d = b.getChannelData(0);
    for (var i = 0; i < d.length; i++) d[i] = (Math.random() - .5) * .0006;
    var s = ctx.createBufferSource(); s.buffer = b; s.loop = true; s.connect(ctx.destination); s.start(0);
  })();
  // Laufendes <audio> soll iOS dazu bringen, den Stummschalter zu ignorieren.
  (function () {
    var n = 8000, v = new DataView(new ArrayBuffer(44 + n)), i;
    function s(o, t) { for (var j = 0; j < t.length; j++) v.setUint8(o + j, t.charCodeAt(j)); }
    s(0, 'RIFF'); v.setUint32(4, 36 + n, true); s(8, 'WAVEfmt '); v.setUint32(16, 16, true);
    v.setUint16(20, 1, true); v.setUint16(22, 1, true); v.setUint32(24, 8000, true); v.setUint32(28, 8000, true);
    v.setUint16(32, 1, true); v.setUint16(34, 8, true); s(36, 'data'); v.setUint32(40, n, true);
    for (i = 0; i < n; i++) v.setUint8(44 + i, 128);
    el = document.createElement('audio');
    el.loop = true; el.setAttribute('playsinline', '');
    el.src = URL.createObjectURL(new Blob([v.buffer], { type: 'audio/wav' }));
  })();
  var seen = -1, moved = Date.now();
  self.wake = function () {
    if (ctx.state !== 'running') { var p = ctx.resume(); if (p && p.catch) p.catch(function () {}); }
    if (el.paused) { var q = el.play(); if (q && q.catch) q.catch(function () {}); }
  };
  // "ok" nur, wenn die Audio-Uhr wirklich läuft
  self.tick = function () {
    if (ctx.currentTime !== seen) { seen = ctx.currentTime; moved = Date.now(); }
    if (!self.ok()) self.wake();
  };
  self.ok = function () { return ctx.state === 'running' && Date.now() - moved < 2000; };
  self.stop = function () {
    var t = ctx.currentTime;
    playing.forEach(function (p) {
      p.g.gain.cancelScheduledValues(t); p.g.gain.setValueAtTime(p.v, t); p.g.gain.linearRampToValueAtTime(0, t + .3);
      try { p.s.stop(t + .35); } catch (e) {}
    });
    playing = [];
  };
  if (mp3) ctx.decodeAudioData(mp3, function (b) { clip = b; self.clip = true; }, function () {});
  self.ring = function (times, vol) {
    self.stop();
    for (var k = 0; k < times; k++) {
      var at = ctx.currentTime + .08 + k * EVERY;
      if (clip) sample(at, vol); else synth(at, vol);
    }
  };
  function sample(t, vol) {
    var s = ctx.createBufferSource(), g = ctx.createGain();
    s.buffer = clip; g.gain.value = vol; s.connect(g); g.connect(out); s.start(t);
    playing.push({ s: s, g: g, v: vol });
  }
  // Reserve, falls die MP3 nicht geladen werden konnte
  function synth(t, vol) {
    var end = t + 1.5, i = 0;
    while (t < end) {
      var s = ctx.createBufferSource(), g = ctx.createGain();
      var v = vol * (i % 2 ? .75 : 1) * (.85 + Math.random() * .15) * Math.min(1, .4 + (end - t) / 3);
      s.buffer = strike; s.playbackRate.value = (i % 2 ? 1.012 : 1) * (.998 + Math.random() * .004);
      g.gain.value = v; s.connect(g); g.connect(out); s.start(t);
      playing.push({ s: s, g: g, v: v });
      t += .23 + Math.random() * .05; i++;
    }
  }
}

function bell(secret) {
  $('bell').style.display = 'block';
  var armed = false, mp3 = null, btn = $('arm'), label = btn.textContent;
  btn.disabled = true; btn.textContent = 'Lade Glockenklang …';
  function loaded() { btn.disabled = false; btn.textContent = label; }
  var x = new XMLHttpRequest();
  x.open('GET', 'glocke.mp3'); x.responseType = 'arraybuffer'; x.timeout = 15000;
  x.onload = function () { if (x.status === 200) mp3 = x.response; };
  x.onloadend = loaded;
  x.send();
  $('arm').onclick = function () {
    if (armed) return;
    armed = true;
    var snd = new Sound(mp3), sess = rnd(8), done = {}, rings = 0;
    var vol = parseFloat(load('vol')) || 1, dur = 3, due = 0;
    snd.wake();
    try { var t = JSON.parse(load('timer')); if (t && t.due > Date.now()) { due = t.due; dur = t.dur; } } catch (e) {}
    function setDue(d) { due = d; save('timer', JSON.stringify({ due: due, dur: dur })); }
    function play(d) { snd.wake(); snd.ring(d, vol); rings++; $('dark').setAttribute('data-rings', rings); $('dark').setAttribute('data-clip', snd.clip ? 1 : 0); }
    function left() { return due ? Math.max(0, Math.ceil((due - Date.now()) / 1000)) : 0; }
    function state(m) { m.to = 'r'; m.sess = sess; m.ok = snd.ok(); m.left = left(); m.vol = vol; return m; }
    var radio = new Radio(secret, 'b', function (m, link) {
      if (m.t === 'ping') { radio.send(state({ t: 'pong', n: m.n }), [link]); return; }
      // Nur Befehle für genau diese Sitzung, jeder höchstens einmal.
      if (m.t !== 'cmd' || m.sess !== sess) return;
      if (!done[m.id]) {
        done[m.id] = { ok: snd.ok() };
        if (m.c === 'ring') play(m.d);
        if (m.c === 'stop') snd.stop();
        if (m.c === 'timer') { dur = m.d; setDue(Date.now() + m.s * 1000); }
        if (m.c === 'cancel') setDue(0);
        if (m.c === 'vol') { vol = m.v; save('vol', vol); }
        radio.send(state({ t: 'ack', id: m.id, did: done[m.id].ok }), radio.links);
      } else if (!link.limited) radio.send(state({ t: 'ack', id: m.id, did: done[m.id].ok }), [link]);
    }, function () {});
    $('bell').style.display = 'none';
    $('dark').style.display = 'block';
    hold($('local'), function () { play(3); });
    document.addEventListener('touchend', snd.wake);
    document.addEventListener('click', snd.wake);
    var lock = function () { if (navigator.wakeLock) navigator.wakeLock.request('screen').catch(function () {}); };
    lock();
    onVisible(function () { snd.wake(); lock(); radio.kick(); });
    setInterval(function () {
      snd.tick();
      if (due && Date.now() >= due) { setDue(0); play(dur); }
      var n = radio.up(), l = left();
      $('dark').className = snd.ok() ? '' : 'bad';
      $('dstate').textContent = !snd.ok() ? 'Kein Ton: Bildschirm antippen' : n ? 'Bereit (' + n + ' von ' + radio.links.length + ' Wegen)' : 'Keine Verbindung, versuche weiter …';
      $('dtimer').textContent = l ? 'Läutet in ' + clock(l) : '';
    }, 250);
  };
}

/* ---------- Fernbedienung ---------- */
function remote(secret) {
  $('remote').style.display = 'block';
  var sess = null, seen = 0, ok = false, left = 0, leftAt = 0, job = null, pings = {};
  var dur = 3, lastLimited = 0, gap = 30000;
  function mark(box, attr, val) {
    [].forEach.call($(box).children, function (b) { b.classList.toggle('on', parseFloat(b.getAttribute(attr)) === val); });
  }
  function online() { return sess && radio.up() && Date.now() - seen < (radio.free().some(function (l) { return l.up; }) ? 13000 : 75000); }
  function heard(m) {
    seen = Date.now(); gap = 30000; sess = m.sess; ok = m.ok; left = m.left; leftAt = Date.now(); mark('vols', 'data-v', m.vol);
  }
  var radio = new Radio(secret, 'r', function (m) {
    if (m.t === 'pong' && pings[m.n]) heard(m);
    if (m.t === 'ack' && job && m.id === job.m.id) {
      heard(m);
      say(m.did ? job.good : 'Angekommen, aber das Glocken-Handy hat keinen Ton. Dort den Bildschirm antippen!');
      clearInterval(job.iv); job = null;
    }
  }, function () {
    radio.links.forEach(function (l) { l.onup = function () { ping([l]); }; });
  });
  function say(t) { $('msg').textContent = t; }
  function ping(links) { var n = rnd(6); pings[n] = 1; radio.send({ to: 'b', t: 'ping', n: n }, links); }
  function cmd(c, extra, good) {
    if (!sess) { say('Glocken-Handy nicht verbunden.'); return; }
    if (job) clearInterval(job.iv);
    var m = { to: 'b', t: 'cmd', c: c, id: rnd(8), sess: sess }, k, tries = 0;
    for (k in extra) m[k] = extra[k];
    var j = job = { m: m, good: good };
    say('Sende …');
    // Bis zur Bestätigung wiederholen; gleiche ID, darum nie doppelt.
    function go() {
      if (tries >= 12) { clearInterval(j.iv); job = null; say('Keine Bestätigung. Notfalls das echte Glöckchen nehmen!'); return; }
      radio.send(m, tries % 5 === 0 ? radio.links : radio.free());
      tries++;
    }
    j.iv = setInterval(go, 800);
    go();
  }
  hold($('ring'), function () { cmd('ring', { d: dur }, 'Es läutet!'); });
  $('stop').onclick = function () { cmd('stop', {}, 'Gestoppt.'); };
  $('cancel').onclick = function () { cmd('cancel', {}, 'Timer gelöscht.'); };
  function each(box, fn) { [].forEach.call($(box).children, function (b) { b.onclick = function () { fn(b); }; }); }
  each('durs', function (b) { dur = +b.getAttribute('data-d'); mark('durs', 'data-d', dur); });
  each('tims', function (b) { cmd('timer', { s: +b.getAttribute('data-t'), d: dur }, 'Timer läuft auf dem Glocken-Handy.'); });
  each('vols', function (b) { cmd('vol', { v: +b.getAttribute('data-v') }, 'Lautstärke geändert.'); });
  mark('durs', 'data-d', dur);
  $('pair').onclick = function () {
    var box = $('pairbox'), show = box.style.display === 'none';
    box.style.display = show ? 'block' : 'none';
    if (!show) return;
    var url = location.href.split('#')[0] + '#glocke=' + secret, q = qrcode(0, 'M');
    q.addData(url); q.make();
    $('qr').innerHTML = q.createSvgTag({ cellSize: 4, margin: 0, scalable: true });
    $('link').value = url;
  };
  if (!load('paired')) { $('pair').onclick(); save('paired', '1'); }
  onVisible(function () { gap = 30000; radio.kick(); });
  setInterval(function () {
    if (document.hidden) return;
    ping(radio.free());
    // ntfy nur prüfen, wenn die anderen Wege schweigen
    if (Date.now() - seen > 10000 && Date.now() - lastLimited > gap) { lastLimited = Date.now(); gap = Math.min(gap * 2, 600000); ping(radio.links); }
  }, 4000);
  setInterval(function () {
    var on = online(), l = left ? Math.max(0, left - Math.floor((Date.now() - leftAt) / 1000)) : 0;
    $('state').className = on && ok ? 'ok' : '';
    $('state').textContent = !on ? 'Glocken-Handy nicht verbunden' : !ok ? 'Verbunden, aber kein Ton: Glocken-Handy antippen' : l ? 'Bereit, läutet in ' + clock(l) : 'Glocke bereit';
    $('ring').disabled = !sess; // auch bei unsicherer Verbindung darf man es versuchen
  }, 250);
}

var m = /^#glocke=([0-9a-f]{32})$/.exec(location.hash);
window.addEventListener('hashchange', function () { location.reload(); });
if (m) bell(m[1]);
else if (load('secret')) remote(load('secret'));
else {
  $('home').style.display = 'block';
  $('mkremote').onclick = function () { var s = rnd(16); save('secret', s); $('home').style.display = 'none'; remote(s); };
}
})();
