# wsjrdp Skripte

Siehe auch [CONTRIBUTING.md](./CONTRIBUTING.md) mit Hinweisen zum Ausführen.

## Umgebungs-Variablen

* `WSJRDP_SCRIPTS_CONFIG` - Die Konfigurations-Dateien, die geladen werden sollen, getrennt durch `:`
  (Default `config-dev.yml`). Die Option `--config` ersetzt diesen Wert.
  Siehe [Konfigurations-Dateien](#konfigurations-dateien).
* `WSJRDP_SCRIPTS_CONFIG_DIR` - Verzeichnis, in dem Konfigurations-Dateien statt im aktuellen
  Verzeichnis gesucht werden (kein Default). Pfade mit Verzeichnis gelten weiterhin ab dem
  aktuellen Verzeichnis.
* `XDG_CONFIG_HOME` - Absoluter Pfad zum Verzeichnis, in dem `wsjrdp_scripts/` mit den eigenen
  Konfigurations-Dateien liegt (Default `~/.config`).
* `WSJRDP_SCRIPTS_START_TIME` - Start-Zeit, wird nur außerhalb von Produktion verwendet (kein Default).

## Konfigurations-Dateien

Empfehlung: Eigene Konfigurations-Dateien in `~/.config/wsjrdp_scripts/`
anlegen. Dort liegen Zugangsdaten außerhalb des Repositorys und gelten
für alle Checkouts und Worktrees. Ist `XDG_CONFIG_HOME` gesetzt, gilt
stattdessen nur `$XDG_CONFIG_HOME/wsjrdp_scripts/`.

* `config-prod.yml` - Zugangsdaten für Produktion.
* `config-dev.local.yml` - Eigene Werte für die Entwicklung. Sie
  überschreiben einzelne Werte aus `config-dev.yml`; nur die
  abweichenden Schlüssel eintragen.

```sh
mkdir -p ~/.config/wsjrdp_scripts
chmod 700 ~/.config/wsjrdp_scripts
```

Mehrere Dateien sind möglich, eine spätere überschreibt einzelne Werte
der vorherigen:

```sh
uv run tools/db_dump.py --config=config-dev.yml --config=andere/config-test.yml
```

Bei einem reinen Dateinamen gelten alle Dateien, die in diesen
Verzeichnissen liegen. Eine spätere überschreibt die vorherigen:

1. `~/.config/wsjrdp_scripts/` bzw. `$XDG_CONFIG_HOME/wsjrdp_scripts/`
2. aktuelles Verzeichnis

Ist `WSJRDP_SCRIPTS_CONFIG_DIR` gesetzt, ersetzt es das aktuelle
Verzeichnis.

Danach folgen auf dieselbe Weise die passenden `*.worktree.yml`-Dateien
und zuletzt die `*.local.yml`-Dateien.

Ein Pfad mit Verzeichnis (auch `./config-test.yml`) wird genau so
verwendet, ohne weitere Suche. Es gelten nur die `*.worktree.yml`- und
die `*.local.yml`-Datei daneben.

Der Wert `null` löscht einen vorherigen Wert. Nur `is_production: true`
lässt sich nicht mehr ändern oder löschen.

Einträge in `mail_accounts` ohne `smtp_server`, `smtp_port`,
`imap_server` oder `imap_port` übernehmen den jeweiligen Wert der
obersten Ebene. Benutzername und Passwort werden nicht übernommen.

`*.worktree.yml`-Dateien werden automatisch erzeugt, z.B. mit den Ports
eines Worktrees. Eigene Werte gehören in die `*.local.yml`-Datei.

## Tools

### Datenbank Dump

Einen dump der konfigurierten Datenbank in eine Datei schreiben. Wenn
`<dump_path>` nicht angegeben ist, dann wird in
`data/<db-name>_<timestamp>.dump` geschrieben.

```sh
uv run tools/db_dump.py [--format=[p,c,t,d]] [--compress=zstd:6] [dump_path]
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/db_dump.py [--format=[p,c,t,d]] [--compress=zstd:6] [dump_path]
```

`--compress` nimmt die Werte von `pg_dump --compress`, z.B. `zstd:9`,
`gzip:6` oder `none`. Standard ist `zstd:6` bei den Formaten `c` und `d`,
sonst keine Komprimierung.

Läuft PostgreSQL in einem Container, geht der Dump mit `pg_dump` im
Container viel schneller als durch einen SSH-Tunnel:

```yaml
db_container: name-des-postgres-containers
db_container_use_sudo: false  # true: sudo -n docker exec
```

Mit `use_ssh_tunnel: true` (Standard) läuft `docker exec` per `ssh` auf
`ssh_host`, sonst auf diesem Rechner. `ssh` fragt bei einem unbekannten
Server, ob der Fingerabdruck stimmt.

Ohne `db_container` und beim Format `d` läuft `pg_dump` auf diesem
Rechner und verbindet sich mit der Datenbank. Ob solche Verbindungen durch
einen SSH-Tunnel gehen, bestimmt `db_use_ssh_tunnel`. Der Schlüssel gilt für
alle Skripte. Fehlt er, gilt der Wert von `use_ssh_tunnel`.

### Datenbank Restore

Einen Datenbank-dump wieder einstellen. Aktuell ist es nicht möglich,
einen Datenbank-dump in Produktion einzuspielen!

```sh
uv run tools/db_restore.py [--no-terminate-other-clients] [dump_path]
```

Nach dem Einspielen trennt das Skript alle Verbindungen zur bisherigen
Datenbank, denn beim Austausch darf niemand verbunden sein. Mit
`--no-terminate-other-clients` trennt es keine Verbindungen und bricht
vor dem Einspielen ab, wenn es welche gibt.

### Datenbank in eine andere Umgebung kopieren

`WSJRDP_SCRIPTS_CONFIG` wird ignoriert. Produktion kann nicht das Ziel sein.
Mit `--source-config-dir` und `--target-config-dir` lassen sich die
Konfigurations-Dateien anderer Checkouts und Worktrees verwenden.

```sh
uv run tools/db_dump_and_restore.py --source-config=config-prod.yml --target-config=config-dev.yml [--dry-run]
uv run tools/db_dump_and_restore.py --source-config=config-dev.yml --target-config=config-dev.yml --target-config-dir=<dir>
```

### Produktions-Datenbank in Development-Umgebung einspielen

Hinweis: Für den restore wird `config-dev.yml` gelesen.

```sh
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/db_dump_and_restore_into_dev.py [--no-terminate-other-clients]
```


## Beispiel-Skripte

Beispiel Skripte finden sich im Unterverzeichnis
[`examples`](./examples/). Um z.B. eine Test-E-Mail zu schicken, kann
man

```sh
uv run examples/example_send_plaintext_email.py
```

aufrufen.


## Zugriff auf Hitobito Test (hit) Umgebung

Siehe auch https://github.com/hitobito/development/blob/master/docker-compose.yml


### PostgreSQL

* Host: `localhost`
* Port: `5432`
* User: `hitobito`
* Password: `hitobito`
* Database: `hitobito_development`


### Mailcatcher

* Host: `localhost`
* WebUI: [`http://localhost:1080`](http://localhost:1080)
* SMTP-Server: `1025`
* SMTP-Port: `1025`


### Hitobito

* URL: [`http://localhost:3000`](http://localhost:3000)


### Send Mail
```bash
# Test mit hitobito dev auf http://localhost:1080/
uv run tools/mailing_from_yml.py tools/$DATUM__$NAME.yml

# Produktiv mit Mailserver
WSJRDP_SCRIPTS_CONFIG=config-prod.yml uv run tools/mailing_from_yml.py tools/$DATUM__$NAME.yml
```
