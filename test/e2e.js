// Zwei Browser + echter MQTT-Broker + nachgebautes ntfy.
var http = require('http'), fs = require('fs'), path = require('path'), assert = require('assert');
var acorn = require('acorn'), WS = require('ws'), aedes = require('aedes')(), chromium = require('playwright').chromium;
var root = path.join(__dirname, '..'), subs = [], ntfyOn = true, mqttOn = true, socks = [], seenMsgs = [];
['app.js', 'qrcode.js'].forEach(function (f) { acorn.parse(fs.readFileSync(path.join(root, f), 'utf8'), { ecmaVersion: 5 }); });
var web = http.createServer(function (q, r) {
  var f = q.url.split('?')[0]; f = f === '/' ? '/index.html' : f;
  try { var b = fs.readFileSync(root + f); r.setHeader('content-type', /js$/.test(f) ? 'text/javascript' : 'text/html; charset=utf-8'); r.end(b); } catch (e) { r.statusCode = 404; r.end(); }
});
var ntfy = http.createServer(function (q, r) {
  r.setHeader('access-control-allow-origin', '*');
  if (!ntfyOn) { r.statusCode = 503; return r.end(); }
  if (/\/sse/.test(q.url)) { r.setHeader('content-type', 'text/event-stream'); r.write('event: open\ndata: {}\n\n'); subs.push(r); return; }
  var b = ''; q.on('data', function (d) { b += d; }).on('end', function () { subs.forEach(function (s) { s.write('data: ' + JSON.stringify({ message: b }) + '\n\n'); }); r.end('{}'); });
});
var mq = http.createServer();
new WS.Server({ server: mq, handleProtocols: function () { return 'mqtt'; } }).on('connection', function (s) {
  if (!mqttOn) return s.terminate();
  socks.push(s); aedes.handle(WS.createWebSocketStream(s));
});
aedes.on('publish', function (p, c) { if (c) seenMsgs.push(p); });
function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
(async function () {
  await Promise.all([[web, 8101], [ntfy, 8102], [mq, 8103]].map(function (x) { return new Promise(function (r) { x[0].listen(x[1], r); }); }));
  var br = await chromium.launch({ args: ['--autoplay-policy=user-gesture-required'] }), errs = [];
  async function phone() {
    var c = await br.newContext({ viewport: { width: 375, height: 667 }, hasTouch: true });
    await c.addInitScript(function () { window.GLOCKE_TEST = { mqtt: ['ws://localhost:8103'], ntfy: 'http://localhost:8102' }; });
    var p = await c.newPage(); p.on('pageerror', function (e) { errs.push(e.message); }); return p;
  }
  var R = await phone(), B = await phone();
  await R.goto('http://localhost:8101/'); await R.click('#mkremote');
  await R.waitForSelector('#qr svg'); if (process.env.SHOT) await R.screenshot({ path: process.env.SHOT + '/pair.png', fullPage: true });
  var url = await R.inputValue('#link');
  await B.goto(url); if (process.env.SHOT) await B.screenshot({ path: process.env.SHOT + '/bell.png' });
  await B.click('#arm');
  function rings() { return B.evaluate(function () { return +document.getElementById('dark').getAttribute('data-rings') || 0; }); }
  function text(p, sel, re, t) { return p.waitForFunction(function (a) { return new RegExp(a[1]).test(document.querySelector(a[0]).textContent); }, [sel, re], { timeout: t || 20000 }); }
  async function press(p, sel, ms) { var b = await p.locator(sel).boundingBox(); await p.locator(sel).scrollIntoViewIfNeeded(); b = await p.locator(sel).boundingBox(); await p.mouse.move(b.x + b.width / 2, b.y + b.height / 2); await p.mouse.down(); await sleep(ms); await p.mouse.up(); }
  await text(R, '#state', 'Glocke bereit'); console.log('ok gekoppelt');
  await R.click('#pair'); if (process.env.SHOT) await R.screenshot({ path: process.env.SHOT + '/remote.png', fullPage: true });
  await press(R, '#ring', 400); await sleep(700); assert.equal(await rings(), 0); console.log('ok kurzes Tippen läutet nicht');
  for (var i = 1; i <= 20; i++) { await press(R, '#ring', 1080); await text(R, '#msg', 'Es läutet'); assert.equal(await rings(), i); }
  console.log('ok 20x läuten, jedes genau einmal');
  var old = seenMsgs.slice();
  old.forEach(function (p) { aedes.publish({ topic: p.topic, payload: p.payload, qos: 0, cmd: 'publish' }, function () {}); });
  aedes.publish({ topic: old[0].topic, payload: Buffer.from('{"b":"{\\"to\\":\\"b\\",\\"t\\":\\"cmd\\",\\"c\\":\\"ring\\"}","s":"00"}'), qos: 0, cmd: 'publish' }, function () {});
  await sleep(1000); assert.equal(await rings(), 20); console.log('ok Wiederholung und Fälschung ignoriert');
  ntfyOn = false; subs.splice(0).forEach(function (s) { s.end(); });
  await press(R, '#ring', 1080); await text(R, '#msg', 'Es läutet'); assert.equal(await rings(), 21); console.log('ok ohne ntfy');
  ntfyOn = true; await sleep(6500);
  mqttOn = false; socks.splice(0).forEach(function (s) { s.terminate(); });
  await sleep(500); await press(R, '#ring', 1080); await text(R, '#msg', 'Es läutet'); assert.equal(await rings(), 22); console.log('ok ohne MQTT, nur ntfy');
  mqttOn = true; await text(R, '#state', 'Glocke bereit'); await sleep(9000);
  await R.evaluate(function () { document.querySelector('[data-t="60"]').setAttribute('data-t', '6'); });
  await R.click('[data-t="6"]'); await text(R, '#msg', 'Timer läuft'); 
  ntfyOn = mqttOn = false; subs.splice(0).forEach(function (s) { s.end(); }); socks.splice(0).forEach(function (s) { s.terminate(); });
  await sleep(7000); assert.equal(await rings(), 23); console.log('ok Timer läutet trotz Totalausfall');
  await text(B, '#dstate', 'Keine Verbindung'); await text(R, '#state', 'nicht verbunden', 5000); console.log('ok Ausfall wird angezeigt');
  await press(B, '#local', 1080); assert.equal(await rings(), 24); console.log('ok Notknopf');
  ntfyOn = mqttOn = true; await text(R, '#state', 'Glocke bereit', 40000);
  await press(R, '#ring', 1080); await text(R, '#msg', 'Es läutet'); assert.equal(await rings(), 25); console.log('ok verbindet sich selbst wieder');
  assert.equal(await B.getAttribute('#dark', 'data-clip'), '1'); console.log('ok MP3 benutzt'); assert.deepEqual(errs, []); console.log('ALLE TESTS OK'); process.exit(0);
})().catch(function (e) { console.error(e); process.exit(1); });
