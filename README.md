# Glocke

Ein Handy läutet, das andere löst aus. Statische Webseite, ohne eigenen Server.

1. Seite auf dem Steuer-Handy öffnen, «Das ist die Fernbedienung» tippen.
2. QR-Code mit dem Glocken-Handy scannen, «Glocke bereit machen» tippen.
3. Auf dem Glocken-Handy: automatische Sperre «Nie», «Nicht stören» ein, Netzteil dran, Safari offen lassen.

Befehle laufen gleichzeitig über zwei öffentliche MQTT-Broker (EMQX, HiveMQ) und ntfy.sh.
Sie sind mit einem Geheimnis signiert, das nur im Link steht und nie übertragen wird.
Timer laufen auf dem Glocken-Handy und brauchen nach dem Stellen keine Verbindung mehr.

Test: `npm install && npm test` (braucht Playwright mit Chromium).

QR-Code: [qrcode-generator](https://github.com/kazuhikoarase/qrcode-generator), MIT, © Kazuhiko Arase.
